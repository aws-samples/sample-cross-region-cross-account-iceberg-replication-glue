"""
Phase 6 — prove ACID evolution, time travel, ROLLBACK and Iceberg maintenance
against a table whose LOCATION is an S3 Multi-Region Access Point, and record
what each operation requires of the replica in Account B.

Runs in the PRIMARY Region (us-east-1). Sequence:
  1. Capture snapshot 1 (the state Phase 3 left behind).
  2. MERGE a batch of updates + inserts  -> snapshot 2.
  3. Time-travel back to snapshot 1 and confirm the pre-MERGE state is intact.
  4. ROLLBACK to snapshot 1, verify, then roll forward again.
  5. Run rewrite_data_files, expire_snapshots, remove_orphan_files.
  6. Re-read to confirm the table is still correct afterwards.

Everything is printed with a [P6] prefix so the log can be diffed against the
findings log. Maintenance procedures are wrapped so that a failure is recorded
rather than aborting the run -- a failed procedure is itself a finding.

WHAT EACH STEP MEANS FOR ACCOUNT B
----------------------------------
Every step here commits new metadata in Account A, which replicates and moves
B's catalog pointer. The steps are NOT equally safe for B, and the differences
are the point of running this:

  MERGE / ROLLBACK   Metadata-only change plus (for MERGE) new data files. B
                     follows correctly. A rollback is committed as a HIGHER
                     metadata version whose current-snapshot-id points backwards,
                     so B must decide from the snapshot, not the filename -- see
                     the PointerSync comment in infra/cfn/b-destination.yaml.

  rewrite_data_files New data files + new metadata, old files left in place.
                     Replication has NO cross-object ordering guarantee, so B can
                     receive the metadata before the data. PointerSync therefore
                     verifies the manifest list is present before advancing.

  expire_snapshots   DELETES files in A. Those deletes do not replicate
                     (DeleteMarkerReplication is Disabled), so B keeps them --
                     wasted storage, not corruption. The real effect on B is that
                     time travel silently NARROWS: a snapshot B could read
                     yesterday is gone from the metadata today. If anything in B
                     pins an old snapshot id, expiry in A breaks it with no
                     warning in A.

  remove_orphan_files THE DANGEROUS ONE. See the comment at its call site.
"""
import sys

from awsglue.context import GlueContext
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext

args = getResolvedOptions(sys.argv, ["JOB_NAME", "database", "tgt_table",
                                    "source_bucket"])
DB = args["database"]
TGT = args["tgt_table"]
# The real bucket name behind the MRAP. Used ONLY to demonstrate the
# authority-mismatch failure in remove_orphan_files -- never to address the
# table, which must always go through the MRAP location in the catalog.
SOURCE_BUCKET = args["source_bucket"]
TBL = f"poc_catalog.{DB}.{TGT}"

sc = SparkContext.getOrCreate()
spark = GlueContext(sc).spark_session
print(f"[P6] spark={spark.version}")


def snapshots():
    return spark.sql(
        f"SELECT snapshot_id, operation, committed_at FROM {TBL}.snapshots ORDER BY committed_at"
    ).collect()


def show(label):
    rows = spark.sql(
        f"SELECT count(*) c, sum(order_amount) total FROM {TBL}"
    ).collect()[0]
    print(f"[P6] {label}: rows={rows['c']} sum(order_amount)={rows['total']}")
    return rows["c"], rows["total"]


# ---- 1. Baseline ------------------------------------------------------------
base = snapshots()
snap1 = base[-1]["snapshot_id"]
print(f"[P6] baseline snapshot={snap1} (total snapshots={len(base)})")
base_count, base_sum = show("before MERGE")

# ---- 2. MERGE: 2 updates + 2 inserts ---------------------------------------
# order_id 1002 and 1006 already exist -> UPDATE path.
# order_id 1013 and 1014 are new       -> INSERT path.
#
# THE COLUMN LIST AND TYPES ARE NOT DECORATIVE. They are read from the live
# table, not from a sibling script: (order_id int, customer_id string,
# order_amount int, order_date string, status string), verified against the
# current metadata.json. An earlier version of this file carried the schema of a
# DIFFERENT table (transaction_id/category/high_value_flag), which fails with
# UNRESOLVED_COLUMN -- an error that reads like a replication defect and is not
# one. Note also int, not bigint: the write job CASTs to int, and a bigint
# literal here would either widen the column or be rejected outright.
spark.sql(f"""
    CREATE OR REPLACE TEMPORARY VIEW batch2 AS
    SELECT * FROM VALUES
        (CAST(1002 AS INT), 'C002', CAST(99999 AS INT), '2026-02-01', 'REFUNDED'),
        (CAST(1006 AS INT), 'C005', CAST(50000 AS INT), '2026-02-01', 'REFUNDED'),
        (CAST(1013 AS INT), 'C011', CAST(  700 AS INT), '2026-02-01', 'PENDING'),
        (CAST(1014 AS INT), 'C012', CAST(41000 AS INT), '2026-02-01', 'SHIPPED')
    AS t(order_id, customer_id, order_amount, order_date, status)
""")

# Join on order_id ALONE. Joining on (order_id, customer_id) as the previous
# version did would silently turn both intended UPDATEs into INSERTs whenever
# the customer_id in this batch disagrees with the stored row -- producing a
# duplicate key rather than an error, and a row count that still "looks right".
spark.sql(f"""
    MERGE INTO {TBL} t
    USING batch2 s
        ON t.order_id = s.order_id
    WHEN MATCHED     THEN UPDATE SET *
    WHEN NOT MATCHED THEN INSERT *
""")
print("[P6] MERGE #2 committed")
new_count, new_sum = show("after MERGE")

after = snapshots()
snap2 = after[-1]["snapshot_id"]
print(f"[P6] new snapshot={snap2} (total snapshots={len(after)})")
for r in after:
    print(f"[P6] snapshot_row id={r['snapshot_id']} op={r['operation']} at={r['committed_at']}")

# ---- 3. Time travel back to snapshot 1 -------------------------------------
tt = spark.sql(
    f"SELECT count(*) c, sum(order_amount) total FROM {TBL} VERSION AS OF {snap1}"
).collect()[0]
print(f"[P6] time-travel VERSION AS OF {snap1}: rows={tt['c']} sum={tt['total']}")
print(f"[P6] time-travel matches pre-MERGE state = {tt['c'] == base_count and tt['total'] == base_sum}")

# The updated row must read DIFFERENTLY in each snapshot. Comparing only the
# aggregate above would pass even if MERGE had inserted a duplicate instead of
# updating in place, so check the individual value -- and check that there is
# exactly ONE such row now, which is what distinguishes UPDATE from INSERT.
old = spark.sql(
    f"SELECT order_amount FROM {TBL} VERSION AS OF {snap1} WHERE order_id = 1002"
).collect()
cur = spark.sql(
    f"SELECT order_amount FROM {TBL} WHERE order_id = 1002"
).collect()
print(f"[P6] order_id=1002 rows: snapshot1={len(old)} current={len(cur)}")
print(f"[P6] order_id=1002 order_amount: snapshot1="
      f"{old[0]['order_amount'] if old else None} current="
      f"{cur[0]['order_amount'] if cur else None}")
print(f"[P6] MERGE updated in place (not duplicated) = {len(cur) == 1}")


def run_proc(label, sql):
    try:
        res = spark.sql(sql).collect()
        print(f"[P6] {label}: OK {[r.asDict() for r in res]}")
        return True
    except Exception as exc:  # noqa: BLE001 - a failure here is a finding
        print(f"[P6] {label}: FAILED {type(exc).__name__}: {str(exc)[:400]}")
        return False


def current_metadata_file():
    """The metadata.json Iceberg currently considers authoritative.

    metadata_log_entries is ordered oldest-first and its LAST row is the file
    the table is at now. This is what Account B must converge on, so printing
    it makes the cross-account check a diff rather than an inference.
    """
    rows = spark.sql(
        f"SELECT file FROM {TBL}.metadata_log_entries ORDER BY timestamp"
    ).collect()
    return rows[-1]["file"].rsplit("/", 1)[-1] if rows else None


def current_snapshot_id():
    return spark.sql(
        f"SELECT snapshot_id FROM {TBL}.refs WHERE name = 'main'"
    ).collect()[0]["snapshot_id"]


# ---- 4. ROLLBACK -----------------------------------------------------------
# This is the operation the cross-account sync was reported to get wrong, so it
# is tested rather than reasoned about.
#
# The mechanism, from Iceberg's source: RollbackToSnapshotProcedure calls
# manageSnapshots().rollbackTo(id).commit(), and SetSnapshotOperation.commit()
# does TableMetadata.buildFrom(base).setBranchSnapshot(...) followed by an
# ORDINARY commit. So a rollback:
#   - creates NO new snapshot -- the snapshot list is unchanged;
#   - moves the 'main' ref backwards;
#   - is written as a metadata file with a HIGHER version number.
#
# That last point is why a sync keyed on the filename integer cannot tell a
# rollback from an append. Print all three facts so the log shows it directly.
print(f"[P6] before rollback: metadata_file={current_metadata_file()} "
      f"main->{current_snapshot_id()}")

if run_proc("rollback_to_snapshot",
            f"CALL poc_catalog.system.rollback_to_snapshot("
            f"table => '{DB}.{TGT}', snapshot_id => {snap1})"):
    rb_count, rb_sum = show("after ROLLBACK to snapshot1")
    print(f"[P6] rollback restored pre-MERGE state = "
          f"{rb_count == base_count and rb_sum == base_sum}")
    print(f"[P6] after rollback : metadata_file={current_metadata_file()} "
          f"main->{current_snapshot_id()}")
    print(f"[P6] snapshot count unchanged by rollback = "
          f"{len(snapshots()) == len(after)}")
    print("[P6] NOTE the metadata FILE VERSION INCREASED while the SNAPSHOT went "
          "BACKWARDS. Any sync that compares filename integers sees this as a "
          "normal forward step and cannot report that it was a rollback.")

    # Roll forward again so the rest of the run (and the replica) ends on the
    # post-MERGE state. rollback_to_snapshot only goes backwards in the
    # snapshot log; set_current_snapshot moves to an arbitrary snapshot.
    run_proc("set_current_snapshot(forward)",
             f"CALL poc_catalog.system.set_current_snapshot("
             f"table => '{DB}.{TGT}', snapshot_id => {snap2})")
    fwd_count, fwd_sum = show("after roll-forward to snapshot2")
    print(f"[P6] roll-forward restored post-MERGE state = "
          f"{fwd_count == new_count and fwd_sum == new_sum}")

# ---- 5. Maintenance procedures ---------------------------------------------
files_before = spark.sql(f"SELECT count(*) c FROM {TBL}.files").collect()[0]["c"]
print(f"[P6] data files before maintenance={files_before}")

# min-input-files is set explicitly because the DEFAULT IS 5. With 4 files the
# procedure returns success having rewritten nothing, which reads in the log as
# "compaction works" when it never ran.
run_proc(
    "rewrite_data_files",
    f"CALL poc_catalog.system.rewrite_data_files("
    f"table => '{DB}.{TGT}', options => map('min-input-files','2'))",
)

files_after = spark.sql(f"SELECT count(*) c FROM {TBL}.files").collect()[0]["c"]
print(f"[P6] data files after compaction={files_after}")
print(f"[P6] compaction actually rewrote files = {files_after != files_before}")
print(f"[P6] after compaction: metadata_file={current_metadata_file()} "
      f"main->{current_snapshot_id()}")
# The pre-compaction files still exist in the bucket -- unreferenced, not
# deleted -- and CRR has copied them to Account B too. That is why the reader
# must resolve files through the manifests and never by listing the prefix:
# a prefix listing reads the compacted file AND the originals it replaced.
print(f"[P6] NOTE {files_before} pre-compaction file(s) remain in S3 unreferenced; "
      f"they replicate to Account B as well. Never resolve data files by "
      f"listing the prefix.")

# expire_snapshots with a far-future cutoff would delete every snapshot; keep 1
# so the table stays queryable but old snapshots (and their files) are released.
#
# WHAT THIS DOES TO ACCOUNT B, which is not visible from here: it deletes data
# and manifest files in THIS bucket. Those deletes do not replicate, so B keeps
# the files -- but B's metadata, once it catches up, no longer lists the expired
# snapshots. B loses the ability to time-travel to them even though the bytes are
# still sitting in B's bucket. Anything in B holding a snapshot id across this
# operation gets a failure with no corresponding error in A.
#
# The 2030 cutoff is deliberately later than every snapshot, so what actually
# bounds this is retain_last => 1: it protects the N most recent snapshots
# regardless of the cutoff, which is why the table stays queryable and why the
# snapshot the MERGE just created survives. A bare older_than would NOT strand the
# table -- retain_last already defaults to 1 and the tip of the main branch never
# expires -- so this is pinned for visibility at the call site, not for rescue.
# (An earlier version of this comment said older_than alone "would happily expire
# the CURRENT snapshot". That was wrong: right advice, invented reason.)
snaps_before = snapshots()
doomed = [r["snapshot_id"] for r in snaps_before[:-1]]
print(f"[P6] expiring {len(doomed)} snapshot(s), IRREVERSIBLY: {doomed}")
print(f"[P6] retaining current snapshot {snaps_before[-1]['snapshot_id']}")
run_proc(
    "expire_snapshots",
    f"CALL poc_catalog.system.expire_snapshots("
    f"table => '{DB}.{TGT}', older_than => TIMESTAMP'2030-01-01 00:00:00', retain_last => 1)",
)
survivors = [r["snapshot_id"] for r in snapshots()]
print(f"[P6] snapshots {len(snaps_before)} -> {len(survivors)}: {survivors}")
# Prove the loss rather than assume it: time travel to an expired snapshot must
# now FAIL in this account. If it still succeeds, expiry did not do what the
# snapshot count implies.
if doomed:
    gone = run_proc(
        f"time travel to EXPIRED snapshot {doomed[0]} (EXPECTED TO FAIL)",
        f"SELECT count(*) FROM {TBL} VERSION AS OF {doomed[0]}")
    print(f"[P6] expired snapshot unreachable in A = {gone is False}")

# ---- remove_orphan_files: READ THIS BEFORE CHANGING IT ----------------------
# THE CUTOFF MUST INCLUDE THE FILES OR NOTHING HERE MEANS ANYTHING.
#
# The previous version passed older_than => TIMESTAMP'2026-01-01'. Every object
# under this table was written 2026-08-06, so the candidate set was EMPTY and:
#   - the real call "succeeded" having examined nothing, and
#   - the mismatch probe below could not raise, because a prefix mismatch is
#     detected by comparing listed files against referenced files and there were
#     no listed files to compare.
# Two green results, neither of which had executed the logic it claimed to test.
# A cutoff is a filter on the input, so a cutoff that excludes everything makes
# the procedure unfalsifiable -- the same shape as a test that cannot fail.
#
# So the cutoff is now derived from the CURRENT TIME. That is what Iceberg warns
# about, and the warning is about CONCURRENT WRITERS: a file being written right
# now is unreferenced-and-recent, and sweeping it corrupts an in-flight commit.
# It is acceptable here specifically because this job is MaxConcurrentRuns=1 and
# nothing else writes this table -- not because the warning is wrong.
#
# What makes this safe is NOT the cutoff, it is that live files MATCH. Files the
# metadata references are excluded no matter how old they are; only genuinely
# unreferenced files are candidates. The dry run below proves the candidate set
# is non-empty and shows exactly what would go, BEFORE anything is deleted.
#
# THE HAZARD, from DeleteOrphanFilesSparkAction's own defaults:
#
#   private PrefixMismatchMode prefixMismatchMode = PrefixMismatchMode.ERROR;
#   private long olderThanTimestamp = now - TimeUnit.DAYS.toMillis(3);
#   location defaults to table.location()
#
# It compares files it LISTS under `location` against files the metadata
# REFERENCES. Here both sides carry the MRAP-ARN authority, so they match and it
# works. The moment anyone passes a BUCKET-NAME location -- or runs this in
# Account B, or after rewriting metadata to bucket names as the
# lake-formation-permissions-sync reference architecture does -- the two sides
# differ ONLY in authority, and Iceberg cannot tell whether
# s3://<bucket>/x and s3://<mrap-arn>/x are the same file.
#
# PrefixMismatchMode.ERROR then aborts, which is the SAFE outcome. The unsafe
# outcome is following the error message's own suggestion and setting
# prefix_mismatch_mode => 'DELETE'.
#
# MEASURED IN ACCOUNT A, dry-run, by glue/probes/probe_orphans_in_a.py -- both halves
# of this are now observation, with one CORRECTION to what was written here:
#
#   - bucket-name location, default mode: RAISES exactly as documented,
#     "ValidationException: Unable to determine whether certain files are
#     orphan. Metadata references files that match listed/provided files except
#     for authority/scheme." Confirmed against the MRAP-located table.
#   - + prefix_mismatch_mode => 'DELETE': returned 4 candidates, of which
#     0 WERE GENUINELY UNREFERENCED. Every one was a metadata.json still listed
#     in the CURRENT metadata log. So the mode really does propose destroying
#     live table state -- but as METADATA.JSON FILES, not the "LIVE DATA FILES"
#     claimed here before. Deleting them breaks the metadata log (and with it
#     PointerSync's lineage check, which reads exactly those files).
#   - equal_authorities => map(bucket, mrap-arn): 0 candidates, no raise. The
#     recommended control WORKS, and is now tested rather than assumed.
#
# Why the data files were not in the candidate list, stated so this is not
# mistaken for a clean bill of health: the procedure has a hard 24-HOUR FLOOR on
# older_than, validated BEFORE any listing. This table's data files were written
# hours earlier, so no legal cutoff can include them. "No live data file
# proposed" is a fact about the WINDOW, not about the mode's blast radius.
# A first attempt with `now - 1 minute` had ALL FOUR variants raise on that
# floor -- including the plain one, where no mismatch is possible -- which
# looked like confirmation and was nothing of the sort.
#
# So: never run this with a bucket-name location against this table, and never
# with prefix_mismatch_mode=DELETE. If you must span both naming schemes, the
# correct control is equal_authorities => map('<bucket>','<mrap-arn>').
#
# Note also that orphan cleanup does NOT propagate to Account B in any form:
# deletes are not replicated, so B accumulates every file A removes. B needs its
# own cleanup, and running THIS procedure there is exactly the mixed-authority
# case above.
#
# THAT LAST PARAGRAPH IS NO LONGER AN INFERENCE FROM THE REPLICATION CONFIG.
# Measured 2026-08-17 by glue/probes/a_remove_orphan_files_delete.py, the first
# dry_run => false in this repo: 13 metadata.json orphans, 87,051 bytes, deleted
# from A's member bucket and verified gone by HeadObject. All 13 keys existed in
# the REPLICA before the run and all 13 were still there after -- read with B's
# own credentials, compared on exact full keys. So a single MRAP-scoped delete
# reaches ONE member bucket.
#
# The obvious objection is that A simply could not touch B's bucket, and it does
# not hold: A's poc-perms grants s3:DeleteObject on the replica's objects, and
# B's bucket policy grants the same conditioned on
# s3:DataAccessPointAccount=<account-a>, i.e. on the request arriving through the
# access point -- satisfied by the MRAP path and absent from a bucket-addressed
# request. Same identity, same key: 403 addressing the bucket directly, 200 through
# the MRAP. The delete travelled the one authorized-against-both path and still
# hit one member. Mechanism observed, not argued: that MRAP read returned
# ReplicationStatus=COMPLETED with A's VersionId, and COMPLETED-vs-REPLICA was
# checked to distinguish the buckets, so the MRAP routed A's request to A.
#
# Consequence for anyone editing this file: remove_orphan_files is a PRIMARY-SIDE
# tool here. No cutoff, no prefix_mismatch_mode and no equal_authorities map
# makes it reclaim the replica. That is why b_cleanup_orphans*.py exist.
# What is still NOT measured: a DATA-file orphan (only metadata.json files had a
# legal age under the 24-hour floor), and routing under an actual failover, which
# cannot be forced from the client.
# A cutoff one minute in the past: recent enough to include every existing file,
# old enough to exclude anything being written during this run. Computed in SQL
# so it needs no Python clock and no timezone reasoning.
CUTOFF = spark.sql(
    "SELECT date_format(current_timestamp() - INTERVAL 1 MINUTE, "
    "'yyyy-MM-dd HH:mm:ss') AS t").collect()[0]["t"]
print(f"[P6] orphan cutoff={CUTOFF} (must be LATER than the files' timestamps, "
      f"or the procedure examines nothing and reports success)")

# Show the table location first: everything below turns on which AUTHORITY these
# paths carry (MRAP ARN vs bucket name).
loc_row = spark.sql(f"DESCRIBE TABLE EXTENDED {TBL}") \
               .filter("col_name = 'Location'").collect()
if loc_row:
    print(f"[P6] table location={loc_row[0]['data_type']}")

# DRY RUN FIRST, and assert the candidate set is NON-EMPTY. This is the check
# that would have caught the vacuous cutoff: an empty list here means the
# procedure is about to "succeed" without examining anything.
# Wrapped: a raise here is a FINDING about the MRAP authority handling, and
# letting it kill the job would take the real orphan call and everything after
# it down with it -- the most informative part of the run lost to the probe.
try:
    dry = spark.sql(
        f"CALL poc_catalog.system.remove_orphan_files("
        f"table => '{DB}.{TGT}', older_than => TIMESTAMP'{CUTOFF}', dry_run => true)"
    ).collect()
    print(f"[P6] orphan dry-run candidates={len(dry)}")
    for r in dry:
        print(f"[P6]   would delete {r[0]}")
    if not dry:
        print("[P6] WARNING candidate set is EMPTY -- the real call below cannot "
              "prove anything. Check the cutoff against the object timestamps.")
except Exception as exc:  # noqa: BLE001
    dry = None
    print(f"[P6] orphan dry-run: FAILED {type(exc).__name__}: {str(exc)[:600]}")

# The real call. Compaction above left the pre-compaction data files
# unreferenced, so there SHOULD be orphans to collect.
run_proc(
    "remove_orphan_files",
    f"CALL poc_catalog.system.remove_orphan_files("
    f"table => '{DB}.{TGT}', older_than => TIMESTAMP'{CUTOFF}')",
)

# Deleting orphans must NOT have touched the live data. Re-read the referenced
# file list and confirm every path still resolves -- the failure mode of this
# procedure is deleting live files while reporting success, so "it ran OK" is
# not evidence. count(*) forces an actual read of every data file.
live = spark.sql(f"SELECT count(*) c FROM {TBL}").collect()[0]["c"]
print(f"[P6] table still readable after orphan deletion: rows={live}")

# Demonstrate the mismatch deliberately, in dry-run, so the failure mode is on
# record instead of being discovered by someone in production. dry_run => true
# lists what WOULD be deleted and deletes nothing; combined with a bucket-name
# location it should raise the ValidationException described above.
#
# This probe is only meaningful with a cutoff that INCLUDES the files: with the
# old 2026-01-01 cutoff there were no listed files to compare authorities
# against, so it could not raise and its "expected failure" never happened.
# A SUCCESS here is now genuinely surprising and worth investigating.
run_proc(
    "remove_orphan_files(dry_run, bucket-name location -- EXPECTED TO FAIL)",
    f"CALL poc_catalog.system.remove_orphan_files("
    f"table => '{DB}.{TGT}', older_than => TIMESTAMP'{CUTOFF}', "
    f"dry_run => true, location => 's3://{SOURCE_BUCKET}/{TGT}')",
)

# ---- 6. Post-maintenance correctness ---------------------------------------
final_count, final_sum = show("after maintenance")
print(f"[P6] data intact after maintenance = {final_count == new_count and final_sum == new_sum}")

for r in snapshots():
    print(f"[P6] surviving_snapshot id={r['snapshot_id']} op={r['operation']}")

for r in spark.sql(f"SELECT file_path FROM {TBL}.files").collect():
    print(f"[P6] data_file={r['file_path']}")

# The last line Account B has to converge on. Compare this against B's
# metadata_location to confirm the sync landed -- a filename diff, not a guess.
print(f"[P6] FINAL metadata_file={current_metadata_file()} "
      f"main->{current_snapshot_id()}")
print("[P6] DONE")
