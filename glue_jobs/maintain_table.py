"""Compaction and snapshot expiry on the MRAP-located table, in the primary.

Linear: measure, compact, measure, expire, measure. No loops, no try/except.
Every claim is a before/after delta rather than the absence of an exception.

The hardened version -- MERGE, time travel, ROLLBACK, remove_orphan_files and the
authority-mismatch demonstration -- is glue/reference/merge_and_maintain.py.
"""
import sys

from awsglue.context import GlueContext
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext

args = getResolvedOptions(sys.argv, ["JOB_NAME", "database", "tgt_table"])
DB = args["database"]
TGT = args["tgt_table"]
TBL = f"poc_catalog.{DB}.{TGT}"

spark = GlueContext(SparkContext.getOrCreate()).spark_session


def files():
    return spark.sql(f"SELECT count(*) c FROM {TBL}.files").collect()[0]["c"]


def snapshots():
    return spark.sql(f"SELECT count(*) c FROM {TBL}.snapshots").collect()[0]["c"]


rows_before = spark.sql(f"SELECT count(*) c FROM {TBL}").collect()[0]["c"]
files_before = files()
print(f"[MAINT] before: rows={rows_before} data_files={files_before} "
      f"snapshots={snapshots()}")

# min-input-files is set explicitly because THE DEFAULT IS 5. With fewer files
# than that the procedure returns success having rewritten nothing, which reads in
# the log as "compaction works" when it never ran.
spark.sql(f"""
    CALL poc_catalog.system.rewrite_data_files(
        table => '{DB}.{TGT}',
        options => map('min-input-files', '2')
    )
""")

files_after = files()
print(f"[MAINT] after compaction: data_files={files_after}")
print(f"[MAINT] compaction actually rewrote files = {files_after != files_before}")

# The pre-compaction files still exist in the bucket, unreferenced, and cross-Region
# replication has copied them to the secondary too. That is why a reader must
# resolve data files through the manifests and NEVER by listing the prefix: a
# prefix listing returns the compacted file AND the originals it replaced.

# retain_last is what bounds this, not older_than: the cutoff below is later than
# every snapshot, so retain_last => 1 is what decides how much survives. It is set
# explicitly for readability, not for rescue -- retain_last already defaults to 1
# and the tip of the main branch never expires, so a bare older_than would NOT
# strand the table. (An earlier version of this comment said older_than alone
# "would happily expire the CURRENT snapshot". That was wrong: right advice,
# invented reason.)
#
# WHAT THIS DOES TO THE SECONDARY, which is not visible from here: it deletes data
# and manifest files in THIS bucket. Those deletes do not replicate, so the
# secondary keeps the bytes -- but once its metadata catches up it can no longer
# time-travel to the expired snapshots. Anything holding a snapshot id across this
# operation fails with no corresponding error in the primary.
spark.sql(f"""
    CALL poc_catalog.system.expire_snapshots(
        table => '{DB}.{TGT}',
        older_than => TIMESTAMP'2030-01-01 00:00:00',
        retain_last => 1
    )
""")

rows_after = spark.sql(f"SELECT count(*) c FROM {TBL}").collect()[0]["c"]
print(f"[MAINT] after expiry: rows={rows_after} snapshots={snapshots()}")

# Maintenance must not change the data. count(*) forces a real read of every
# referenced data file, so this also proves nothing live was deleted.
assert rows_after == rows_before, f"ROW COUNT CHANGED {rows_before} -> {rows_after}"
print("[MAINT] data unchanged")
print("[MAINT] DONE")
