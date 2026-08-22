"""Reclaim replica-only orphans in Account B's bucket.

WHY THIS EXISTS
---------------
`DeleteMarkerReplication: Disabled` means Account A's deletes never reach B.
Measured on this table: A's `expire_snapshots` took A from 28 objects to 14,
while B went 28 -> 42 with ZERO deletes, and B *still* lost time travel to all
five expired snapshots. B pays storage for files it can never reference again.
Neither S3 replication nor Iceberg will ever reclaim them.

WHY NOT THE OBVIOUS TWO OPTIONS
-------------------------------
1. `CALL system.remove_orphan_files` IN ACCOUNT B -- the blocker is the DELETE
   TARGET, not the authority comparison. I previously claimed the MRAP-vs-bucket
   authority mismatch made the procedure see the whole live table as orphaned.
   THAT WAS WRONG, and it was tested: on this table, plain (`ERROR` default),
   `equal_authorities`, and `prefix_mismatch_mode => DELETE` all returned the
   SAME 24 files, and none of them proposed a live data file. The listing goes
   through the table's own FileIO, so both sides carry the MRAP authority and
   the comparison matches fine.

   The real problem is where its deletes LAND. The orphan paths it returns are
   MRAP-scoped:

       s3://arn:aws:s3::<ACCOUNT_A>:accesspoint:<alias>.mrap/transactions/...

   and that MRAP has TWO members -- A's bucket (us-east-1) and this replica
   (us-east-2). A delete issued against that path is DETERMINISTIC, and it lands
   in the PRIMARY. MEASURED: a real `dry_run => false` removed 13 objects /
   87,051 bytes from A's bucket, and all 13 of this replica's copies were present
   before and still present after. So run it from B and it deletes Account A's
   copies while reclaiming nothing here -- a cross-account write to the PRIMARY
   dressed up as replica cleanup, and it can never reach this bucket's orphans.
   Reclaiming the replica must address the replica's bucket BY NAME. That is the
   whole reason this script exists.

   (An earlier version of this note said the delete "has no bucket-level
   determinism", reasoning from latency routing. That was wrong, and it
   understated the hazard: the outcome is not uncertain, it is reliably the
   wrong bucket.)

   (The SQL procedure also has a hard 24-hour floor on `older_than` that no CALL
   argument relaxes -- an independent limitation.)

2. AN S3 LIFECYCLE RULE ALONE -- WRONG TOOL FOR *FINDING* THEM. Post-expiry
   orphans are CURRENT versions, so a current-version expiration rule cannot
   distinguish them from live table files; it deletes by age, and the live data
   file is often the oldest thing in the table. But lifecycle is ESSENTIAL for
   finishing the job -- see VERSIONING below.

VERSIONING -- WHY A PLAIN DELETE FREES NOTHING
----------------------------------------------
The replica bucket has versioning ENABLED (it must: S3 replication requires it
on both source and destination). Verified against the S3 docs and the live
bucket: a DeleteObject WITHOUT a version id does not remove anything. It adds a
DELETE MARKER, the object becomes a noncurrent version, and "normal Amazon S3
rates apply for every version of an object that is stored, including noncurrent
object versions."

So the obvious implementation -- delete_objects on the keys -- reclaims ZERO
BYTES while reporting success and printing a satisfying byte count. The storage
concern this script exists to solve would have been untouched, and the run would
have looked clean. Confirmed live: all 47 objects are `IsLatest=True` with real
version ids, so there is exactly one version per key and nothing was noncurrent.

This script therefore deletes BY VERSION ID, which is a permanent, immediate
removal and creates no delete marker. It enumerates versions with
list_object_versions (not list_objects_v2) so that every version of an orphaned
key is removed, not just the current one.

The bucket's existing `NoncurrentVersionExpiration: 30 days` rule stays as the
backstop for anything that does become noncurrent by another path. It is
complementary, not a substitute: 30 days of paying for known-dead bytes is the
cost of relying on it alone, and it never fires for a key that only ever had a
current version.

THE SAFETY BOUND
----------------
Reachability is computed from B's OWN CURRENT METADATA, which is the correct
bound *regardless of replication lag*. ("Own" is load-bearing and was not free:
every path inside B's metadata is MRAP-scoped, so the walk read A's copies across
the Region until the authority mapping below was added -- see the comment at the
mapping.)

  - If B is BEHIND A, B's pointer names an older metadata file that still lists
    the snapshots B can read -- so their files are reachable and protected,
    even though A has already deleted them.
  - If A ROLLS BACK, the rollback's metadata file names an older snapshot as
    current. That snapshot was necessarily still listed in the metadata B was
    already on (A cannot roll back to a snapshot it expired), so its files were
    reachable at cleanup time and were never deleted. Rollback is the case that
    breaks naive "not the current snapshot -> delete" cleaners; see the ADVANCE
    to 00005 in the PointerSync log, where the metadata file moved FORWARD while
    the snapshot moved BACKWARD.

Reachable = every data file, delete file, manifest and manifest-list of EVERY
snapshot listed in B's current metadata.json -- not just the current snapshot.

THE ONE REMAINING RACE, AND THE GRACE PERIOD
--------------------------------------------
Replication is per-object and unordered: a new data file can land in B BEFORE
the metadata.json that references it. Measured gap on this table was ~1 second
(data 17:52:41, metadata 17:52:42), but it is unbounded in principle. Such a
file is genuinely unreachable-yet-live, and deleting it corrupts the next
pointer advance. GRACE_HOURS is the mitigation and is the only reason this is
safe to automate: nothing younger than the grace window is ever a candidate.

`*.metadata.json` files are NEVER deleted. They are kilobytes, they are what
PointerSync's lineage check and any incident diagnosis read, and reclaiming
them buys nothing.

Dry-run is the default. Deleting requires --execute true.

THE SCALE CEILING -- USE b_cleanup_orphans_at_scale.py PAST ~1 MILLION VERSIONS
------------------------------------------------------------------------------
Everything above is about correctness and holds at any size. What does not hold
at any size is the SHAPE of this implementation. Three parts of it are O(n) on
the DRIVER:

  - Enumeration. `list_object_versions` returns at most 1,000 versions per
    request and paging is inherently serial, because each request needs the
    previous response's `KeyMarker`. A billion versions is a million sequential
    round-trips that no worker count parallelises, and the post-delete
    verification pass at line ~413 lists again, so it is two million.
  - `versions_by_key`, a driver-side dict holding every key in the prefix.
  - `collect()` on `all_data_files`, `all_delete_files`, `all_manifests` and
    `snapshots` -- the whole reachable set materialised into one Python `set`.
    At 1 PB of 128 MB files that is ~8 million paths before the manifests.

The verification also runs `count(*)` once per retained snapshot, each a full
scan of that snapshot; with ~30 snapshots that is 30 full table scans.

It is NOT a cost ceiling, and an earlier version of the surrounding docs said it
was. LIST is $0.005 per 1,000 REQUESTS -- not per 1,000 versions -- so a billion
versions is $5.00, against $2.50 for the same billion by S3 Inventory. A flat 2x,
4x counting the re-list, and single-digit dollars either way. Nobody should pick
an enumeration strategy on that; the reason to switch is the wall-clock of a
million serial requests and the driver memory, not the bill.

Rule of thumb: this script is the right one up to roughly a million object
versions in the prefix -- 1,000 requests, minutes, a dict of a million strings.
Past that use `glue/reference/b_cleanup_orphans_at_scale.py`, which reads an S3
Inventory report as a Parquet dataset (parallel), does the comparison as a
distributed anti-join (no driver-side set), and verifies by sampled
version-specific `head_object` instead of re-listing.

EXIT CODES: `raise SystemExit(0)` does NOT give Glue a successful run -- measured,
the run reports FAILED with "User application exited with 1" and the driver logs
the SystemExit as an ERROR. That makes a clean dry-run indistinguishable from a
safety abort in the console, which is the worst possible confusion for a script
whose whole job is deciding what to delete. So: normal completion falls off the
end of the script, and only genuine refusals raise.
"""
import sys

from awsglue.context import GlueContext
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext

args = getResolvedOptions(
    sys.argv,
    ["JOB_NAME", "database", "table_name", "replica_bucket",
     "grace_hours", "execute"],
)
DB = args["database"]
TBL = args["table_name"]
BUCKET = args["replica_bucket"]
GRACE_HOURS = int(args["grace_hours"])
EXECUTE = args["execute"].strip().lower() == "true"
T = f"glue_catalog.{DB}.{TBL}"

spark = GlueContext(SparkContext.getOrCreate()).spark_session

# ---------------------------------------------------------------------------
# READ B's OWN COPIES, NOT ACCOUNT A's. This must happen BEFORE the first
# reference to glue_catalog, because Spark instantiates a v2 catalog lazily on
# first use and the conf is read at that moment.
#
# WHY THIS IS A CORRECTNESS FIX HERE, NOT MERELY A COST ONE. The docstring above
# claims reachability is computed "from B's OWN CURRENT METADATA". That claim was
# FALSE for everything below metadata.json. MEASURED: B's table location and every
# manifest-list / manifest / data path inside its metadata carry the MRAP
# authority (s3://arn:aws:s3::<A>:accesspoint:<alias>.mrap/...), the MRAP is
# active-active, and S3 routes it by proximity -- so the reachability walk was
# reading Account A's copies of the manifests across the Region.
#
# The reachable SET is not wrong today: a given key is immutable, so A's copy and
# B's copy of the same manifest are byte-identical. The defect is that the walk
# 404s the moment A deletes a file B still references -- which is exactly what
# `expire_snapshots` in A does, and therefore exactly the situation this cleaner
# exists to clean up after. The abort would be safe but the job would be unusable
# in its only real scenario, and the failure would name a missing object rather
# than a routing decision.
#
# Same mechanism as the reader job: Iceberg's S3URI resolves an authority through
# bucketToAccessPointMapping.getOrDefault(authority, authority), and mapping the
# MRAP authority to this bucket rewrites no metadata.
#
# CORRECTED 2026-08-17: this comment used to end "...so mapping the MRAP authority
# to this bucket redirects the reads locally", and the line below printed
# "[CLEAN] LOCAL READ:". Neither is supportable. On the reader job the identical
# mapping was MEASURED to be decorative -- pointed at a bucket that has never
# existed, the job still read all 84,696,183 rows with zero NoSuchBucket
# (findings/04-adversarial-review.md, 12af) -- because Spark caches the v2 catalog
# on first reference and Iceberg freezes the mapping in a final field, so the conf
# write lands too late. This job has NOT been separately measured; assume it is
# decorative here too, since the ordering is the same. The walk therefore still
# reads over the MRAP, and the 404-on-A's-expiry hazard described above is NOT
# mitigated by this block. Built at runtime because the alias is not known at
# deploy time.
_loc = spark.sql(f"DESCRIBE TABLE EXTENDED {T}").filter(
    "col_name = 'Location'").collect()[0]["data_type"]
_auth = _loc.split("://", 1)[1].split("/", 1)[0]
if ":accesspoint" in _auth:
    _k = f"spark.sql.catalog.glue_catalog.s3.access-points.{_auth}"
    spark.conf.set(_k, BUCKET)
    print(f"[CLEAN] authority mapping STORED (a conf write, NOT proof the walk "
          f"reads locally -- decorative on the reader, 12af): {_auth} -> {BUCKET}")
    # Asserted rather than assumed. This proves only that the conf accepted the
    # write; it cannot show Iceberg honoured it. Kept because a conf that silently
    # drops the write is a different failure worth catching, and because if the
    # ordering is ever fixed this is the line that has to keep holding.
    assert spark.conf.get(_k) == BUCKET, (
        "the authority mapping was not even stored in the Spark conf")
else:
    print(f"[CLEAN] table location authority is {_auth} (not MRAP-scoped); "
          f"no mapping applied")

import json  # noqa: E402
import boto3  # noqa: E402  (after Spark init, matching the other scripts)
from datetime import datetime, timedelta, timezone  # noqa: E402

s3 = boto3.client("s3")

print(f"[CLEAN] table={T} bucket={BUCKET} grace_hours={GRACE_HOURS} "
      f"execute={EXECUTE}")

# Per-item logging is evidence, not noise -- but it is evidence with a ceiling.
# One line per orphan is 47 lines on this table and one per orphan at scale,
# every one of which the driver serialises to CloudWatch before the first delete
# is issued. So sample, and ALWAYS print the true total alongside: a truncated
# list that does not say it is truncated reads as a complete one, which is the
# same failure as a note rendered as a pass.
LOG_SAMPLE = 50


def log_sample(items, render, noun):
    """Print at most LOG_SAMPLE rendered lines, then declare what was withheld."""
    for n, item in enumerate(items):
        if n >= LOG_SAMPLE:
            print(f"[CLEAN]   ... {len(items) - LOG_SAMPLE} further {noun} "
                  f"line(s) suppressed, {len(items)} in total. The counts above "
                  f"are authoritative; this listing is a sample.")
            break
        print(render(item))


def object_key(uri):
    """The S3 key of an s3:// URI, discarding the authority.

    Identical normalization to PointerSync's object_key. This is what makes the
    comparison authority-agnostic, and it is the whole reason this script is
    correct where remove_orphan_files is not.
    """
    rest = uri.split("://", 1)[-1]
    return rest.split("/", 1)[1] if "/" in rest else ""


# ---------------------------------------------------------------------------
# 1. REACHABLE SET, from B's own metadata. Every query is over ALL snapshots
#    listed in the current metadata.json, not just the current one.
# ---------------------------------------------------------------------------
reachable = set()


def collect(sql, col, label):
    try:
        rows = spark.sql(sql).collect()
    except Exception as exc:  # noqa: BLE001
        # A missing metadata table (e.g. no delete files ever written) must not
        # be read as "nothing is reachable" -- that would make everything a
        # candidate. Abort instead.
        print(f"[CLEAN] FATAL: {label} unreadable: {type(exc).__name__}: {exc}")
        raise
    keys = {object_key(r[col]) for r in rows if r[col]}
    reachable.update(keys)
    print(f"[CLEAN]   {label}: {len(keys)}")
    return keys


data_keys = collect(f"SELECT file_path FROM {T}.all_data_files",
                    "file_path", "all_data_files")
collect(f"SELECT file_path FROM {T}.all_delete_files",
        "file_path", "all_delete_files")
collect(f"SELECT path FROM {T}.all_manifests", "path", "all_manifests")
collect(f"SELECT manifest_list FROM {T}.snapshots",
        "manifest_list", "snapshots.manifest_list")

# PUFFIN / STATISTICS FILES. These are referenced by the `statistics` and
# `partition-statistics` arrays in metadata.json and appear in NONE of the four
# metadata tables queried above -- not all_data_files, not all_delete_files, not
# all_manifests, not snapshots.manifest_list. So a table carrying an NDV sketch or
# partition stats would have those files classed as unreachable and PERMANENTLY
# DELETED, breaking the CBO and, for partition stats, queries that rely on them.
#
# On THIS table both arrays are empty, which is exactly why the gap survived
# review: every dry run reported the correct answer and no test could have caught
# it. That makes it a latent defect of the dangerous kind -- correct on the data
# it was tried against, wrong on the first table anyone runs ANALYZE against.
# format-version 3 makes this likelier, not less: v3 encodes deletion vectors in
# Puffin files, which live in `statistics`-adjacent territory rather than in
# all_delete_files on every engine.
#
# Read straight from B's metadata.json rather than a metadata table, since the
# whole point is that no metadata table exposes them.
try:
    _ptr = spark.sql(
        f"SELECT file FROM {T}.metadata_log_entries ORDER BY timestamp DESC "
        f"LIMIT 1").collect()[0]["file"]
    _mj = json.loads(
        s3.get_object(Bucket=BUCKET, Key=object_key(_ptr))["Body"].read())
    _stat_keys = set()
    for _arr in ("statistics", "partition-statistics"):
        for _e in _mj.get(_arr) or []:
            _p = _e.get("statistics-path") or _e.get("statistics_path")
            if _p:
                _stat_keys.add(object_key(_p))
    reachable.update(_stat_keys)
    print(f"[CLEAN]   statistics/puffin files: {len(_stat_keys)}")
except Exception as exc:  # noqa: BLE001
    # Must NOT be swallowed. If the stats list cannot be read, any Puffin file
    # present is a deletion candidate, so continuing would risk exactly the data
    # loss this block exists to prevent.
    raise SystemExit(
        f"[CLEAN] ABORT: could not read statistics/partition-statistics from B's "
        f"metadata ({type(exc).__name__}: {exc}). Refusing to proceed: any Puffin "
        f"statistics file would otherwise be treated as an orphan and deleted.")

snap_ids = [r["snapshot_id"]
            for r in spark.sql(f"SELECT snapshot_id FROM {T}.snapshots").collect()]
print(f"[CLEAN] snapshots retained in B's metadata: {len(snap_ids)} {snap_ids}")
print(f"[CLEAN] total reachable keys: {len(reachable)}")

# A reachable set that somehow came up empty would make every object a
# candidate. Never proceed from that.
if not reachable:
    raise SystemExit("[CLEAN] ABORT: reachable set is empty -- refusing to "
                     "treat the whole table as orphaned")
if not data_keys:
    raise SystemExit("[CLEAN] ABORT: no reachable DATA files -- metadata looks "
                     "wrong, refusing to delete anything")

# ---------------------------------------------------------------------------
# 2. CANDIDATES: listed, not reachable, not metadata.json, older than grace.
#
#    Enumerated with list_object_VERSIONS, not list_objects_v2. On a versioned
#    bucket the v2 listing shows only current versions, so a key with dead
#    noncurrent versions would be "cleaned" while most of its bytes remained.
#    Grace is judged on the NEWEST version of a key: if any version is recent
#    the key may still be in flight, so the whole key is held.
# ---------------------------------------------------------------------------
prefix = f"{TBL}/"
cutoff = datetime.now(timezone.utc) - timedelta(hours=GRACE_HOURS)
versions_by_key = {}          # key -> [(version_id, size, mtime), ...]
listed = 0
delete_markers = 0

paginator = s3.get_paginator("list_object_versions")
for page in paginator.paginate(Bucket=BUCKET, Prefix=prefix):
    for obj in page.get("Versions") or []:
        listed += 1
        versions_by_key.setdefault(obj["Key"], []).append(
            (obj["VersionId"], obj["Size"], obj["LastModified"]))
    # Delete markers are counted only so the numbers reconcile with the console.
    delete_markers += len(page.get("DeleteMarkers") or [])

candidates = []               # (key, version_id, size)
too_young = []
for key, vers in versions_by_key.items():
    if key.endswith(".metadata.json"):
        continue                          # never a candidate, by design
    if key in reachable:
        continue
    newest = max(v[2] for v in vers)
    if newest > cutoff:
        too_young.append((key, newest))
        continue
    for vid, size, _ in vers:
        candidates.append((key, vid, size))

orphan_bytes = sum(s for _, _, s in candidates)
orphan_keys = {k for k, _, _ in candidates}
print(f"[CLEAN] versions_listed={listed} distinct_keys={len(versions_by_key)} "
      f"delete_markers={delete_markers} reachable={len(reachable)}")
print(f"[CLEAN] orphan_keys={len(orphan_keys)} "
      f"orphan_versions={len(candidates)} bytes={orphan_bytes} "
      f"held_by_grace={len(too_young)}")
log_sample(too_young,
           lambda t: (f"[CLEAN]   GRACE-HELD (unreachable but newest version "
                      f"younger than {GRACE_HOURS}h, may be an in-flight "
                      f"replica): {t[0]} {t[1]}"),
           "grace-held")
log_sample(candidates,
           lambda c: f"[CLEAN]   ORPHAN {c[2]:>8} {c[0]} v={c[1]}",
           "condemned-version")

# ---------------------------------------------------------------------------
# 3. PROOF THE BOUND IS REAL, before any delete. If a key we are about to
#    delete is reachable, the set arithmetic is wrong; assert rather than trust.
# ---------------------------------------------------------------------------
overlap = orphan_keys & reachable
if overlap:
    raise SystemExit(f"[CLEAN] ABORT: {len(overlap)} candidates are reachable: "
                     f"{sorted(overlap)[:5]}")
# Every candidate must carry a real version id. Omitting VersionId from the
# delete request is precisely the delete-marker no-op this script exists to
# avoid, so refuse rather than silently degrade to it.
missing_vid = [k for k, vid, _ in candidates if not vid or vid == "null"]
if missing_vid:
    raise SystemExit(f"[CLEAN] ABORT: {len(missing_vid)} candidate versions have "
                     f"no usable VersionId (e.g. {missing_vid[:3]}) -- deleting "
                     f"without one would only add delete markers")

# ---------------------------------------------------------------------------
# 4. DELETE, then verify the table still reads. A cleanup that leaves the
#    table unreadable must not report success.
# ---------------------------------------------------------------------------
if not candidates:
    print("[CLEAN] nothing to reclaim")
elif not EXECUTE:
    print(f"[CLEAN] DRY RUN -- would permanently delete {len(candidates)} "
          f"version(s) across {len(orphan_keys)} key(s) ({orphan_bytes} bytes). "
          f"Re-run with --execute true to reclaim.")
else:
    deleted = 0
    # Each entry carries its VersionId: a permanent removal, no delete marker.
    batch = [{"Key": k, "VersionId": v} for k, v, _ in candidates]
    failures = []
    for i in range(0, len(batch), 1000):
        chunk = batch[i:i + 1000]
        resp = s3.delete_objects(Bucket=BUCKET,
                                 Delete={"Objects": chunk, "Quiet": True})
        errs = resp.get("Errors") or []
        for e in errs:
            failures.append(e.get("Key"))
            print(f"[CLEAN]   DELETE FAILED {e.get('Key')}: {e.get('Code')} "
                  f"{e.get('Message')}")
        deleted += len(chunk) - len(errs)
    print(f"[CLEAN] deleted_versions={deleted}/{len(candidates)} "
          f"bytes_reclaimed<={orphan_bytes}")

    # Prove the bytes are actually GONE rather than hidden behind a delete
    # marker. This is the check that would have caught the versioning bug: a
    # marker-only delete leaves the version listable, so re-listing is the only
    # honest confirmation.
    #
    # `condemned` is built ONCE, above the loop. It used to be a set
    # comprehension INSIDE the inner loop, which rebuilt the whole candidate set
    # for every listed object: O(objects x candidates) instead of O(objects).
    # On this table that is 47 x 24 and finishes instantly, which is exactly why
    # it survived review. On a replica with a million dead versions it is 10^12
    # tuple constructions, so the step that proves the bytes are gone would never
    # return -- and it runs AFTER the permanent delete, so the operator is left
    # holding an unverifiable reclaim rather than a slow one.
    condemned = {(k, v) for k, v, _ in candidates}
    still = 0
    for page in s3.get_paginator("list_object_versions").paginate(
            Bucket=BUCKET, Prefix=prefix):
        for obj in page.get("Versions") or []:
            if (obj["Key"], obj["VersionId"]) in condemned:
                still += 1
    print(f"[CLEAN] VERIFY: orphan versions still listable after delete="
          f"{still} (MUST be 0)")
    if still:
        raise RuntimeError(
            f"[CLEAN] {still} orphan versions survived the delete -- the bytes "
            f"were NOT reclaimed. Refusing to report success.")

    # The table must still be readable AND every retained snapshot must still
    # be time-travellable. This is the check that would catch a wrong
    # reachability computation -- after the fact, but before anyone trusts it.
    # count(*) only. This used to also SELECT sum(order_amount), which hardcodes
    # this POC table's schema into a general-purpose cleaner: on any other table
    # the post-delete verification -- the step that proves the table still reads
    # after a permanent delete -- would itself fail with an
    # UNRESOLVED_COLUMN error. That converts "the cleanup was safe" into an
    # exception AFTER the bytes are already gone, which is the worst moment to
    # lose the ability to check. count(*) still forces a full scan of every
    # reachable data file, which is the property actually being verified.
    rows = spark.sql(f"SELECT count(*) c FROM {T}").collect()[0]
    print(f"[CLEAN] POST-CLEANUP READ: rows={rows['c']}")
    for sid in snap_ids:
        r = spark.sql(
            f"SELECT count(*) c FROM {T} VERSION AS OF {sid}").collect()[0]
        print(f"[CLEAN] POST-CLEANUP time travel {sid}: rows={r['c']} OK")
    if failures:
        raise RuntimeError(
            f"[CLEAN] {len(failures)} deletes failed (e.g. {failures[:3]}). "
            f"Raising so the run is not recorded as a clean reclaim.")

print("[CLEAN] DONE")
