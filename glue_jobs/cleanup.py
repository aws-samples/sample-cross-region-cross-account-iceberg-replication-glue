"""REPORT the replica's orphaned bytes. Deletes nothing, by design.

Because S3 deletes are not replicated, the secondary accumulates every file the
primary removes. Nothing in S3 or Iceberg reclaims them. This job measures the
waste so you can see it; it does not touch it.

WHAT THIS REPORT OVERSTATES, and deliberately does not correct for:

  - No grace window. The reference cleaner never counts anything whose newest
    version is younger than --grace_hours, because a data file replicates a beat
    before the metadata.json that references it, so a just-arrived file looks
    unreachable. On the live table a 6-hour window held 4 files back. Numbers here
    are an upper bound, not a delete list.
  - No Puffin / statistics files. They are referenced by the `statistics` and
    `partition-statistics` arrays in metadata.json and by NONE of the four metadata
    tables below, so on any table you have run ANALYZE against they appear here as
    orphans. Both arrays are empty on the POC table, which is exactly why this gap
    is easy to miss.

DELETING IS DELIBERATELY NOT IN THIS FILE, and that is not tidiness -- a
simplified deleter is a dangerous one. Reclaiming the replica safely needs six
guards this file does not have, every one added after a MEASURED defect:

  1. delete BY VersionId -- on a versioned bucket a plain delete adds a delete
     marker and frees ZERO bytes while printing a satisfying byte count;
  2. the two exclusions above -- Puffin files and the grace window;
  3. the MRAP authority mapping -- without it the reachability walk reads the
     PRIMARY account's manifests across the Region, and 404s in exactly the
     scenario the cleaner exists for;
  4. re-listing after the delete -- the only honest proof the bytes are gone
     rather than hidden behind a marker;
  5. a post-delete read plus time travel on every retained snapshot;
  6. Errors[] inspection -- S3 delete-objects returns HTTP 200 with per-key
     failures inside the body.

Use glue/reference/b_cleanup_orphans.py to actually delete. It is longer because
each of those six is a defect it caught.
"""
import sys

import boto3
from awsglue.context import GlueContext
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext

args = getResolvedOptions(sys.argv, ["database", "table_name", "replica_bucket"])
DB = args["database"]
TBL = args["table_name"]
BUCKET = args["replica_bucket"]
T = f"glue_catalog.{DB}.{TBL}"

spark = GlueContext(SparkContext.getOrCreate()).spark_session

# Read the SECONDARY's own copies. Every path inside its metadata is MRAP-scoped
# and the MRAP is active-active, so without this the walk below reads the primary
# account's manifests across the Region. Must be set before the first reference to
# glue_catalog: Spark instantiates a v2 catalog lazily and reads the conf then.
LOC = spark.sql(f"DESCRIBE TABLE EXTENDED {T}") \
           .filter("col_name = 'Location'").collect()[0]["data_type"]
AUTHORITY = LOC.split("://", 1)[1].split("/", 1)[0]

# Guarded, not unconditional. Setting this for a bucket-name authority maps a
# bucket to itself: a no-op that prints a reassuring "local read" line. A table
# whose paths are not MRAP-scoped is the design being broken, and it must not look
# identical in the log to one that works.
#
# CORRECTED 2026-08-17: the line below printed "[REPORT] LOCAL READ:". The same
# mapping was MEASURED to be decorative on the reader job -- pointed at a bucket
# that has never existed it read all 84,696,183 rows with zero NoSuchBucket
# (findings/04-adversarial-review.md, 12af) -- because the conf write lands after
# Spark has cached the catalog. The line reports a conf write, not a route.
if ":accesspoint" in AUTHORITY:
    KEY = f"spark.sql.catalog.glue_catalog.s3.access-points.{AUTHORITY}"
    spark.conf.set(KEY, BUCKET)
    print(f"[REPORT] authority mapping STORED (a conf write, NOT proof of a local "
          f"read -- decorative on the reader, 12af): {AUTHORITY} -> {BUCKET}")
else:
    print(f"[REPORT] location authority is {AUTHORITY} (not MRAP-scoped); "
          f"no mapping applied")

# Reachable = everything referenced by EVERY snapshot in the secondary's current
# metadata, not just the current snapshot. Using the current snapshot alone would
# count the files a lagging or rolled-back reader still needs. Compared by KEY,
# which makes the comparison authority-agnostic.
KEYS_SQL = f"""
    SELECT file_path AS p FROM {T}.all_data_files
    UNION SELECT file_path FROM {T}.all_delete_files
    UNION SELECT path      FROM {T}.all_manifests
    UNION SELECT manifest_list FROM {T}.snapshots
"""
reachable = {r["p"].split("://", 1)[-1].split("/", 1)[1]
             for r in spark.sql(KEYS_SQL).collect() if r["p"]}
print(f"[REPORT] reachable keys={len(reachable)}")

# An empty reachable set would make every object look orphaned. Never proceed.
assert reachable, "reachable set is empty -- refusing to report the whole table as waste"

# list_object_VERSIONS, not list_objects_v2: on a versioned bucket v2 shows only
# current versions, so dead noncurrent bytes would go uncounted.
pages = boto3.client("s3").get_paginator("list_object_versions") \
             .paginate(Bucket=BUCKET, Prefix=f"{TBL}/")
versions = [v for page in pages for v in page.get("Versions") or []]

# *.metadata.json is never waste: kilobytes, and it is what the pointer-sync
# lineage check and any incident diagnosis read.
orphans = [v for v in versions
           if not v["Key"].endswith(".metadata.json")
           and v["Key"] not in reachable]

print(f"[REPORT] versions listed={len(versions)} orphan versions={len(orphans)}")
print(f"[REPORT] upper-bound reclaimable bytes={sum(v['Size'] for v in orphans)}")
print(f"[REPORT] distinct orphan keys={len({v['Key'] for v in orphans})}")
print("[REPORT] UPPER BOUND: no grace window and no Puffin exclusion applied -- "
      "see the docstring. Not a delete list.")
print("[REPORT] nothing was deleted -- use glue/reference/b_cleanup_orphans.py")
print("[REPORT] DONE")
