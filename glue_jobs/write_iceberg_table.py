"""Create an Iceberg table at a Multi-Region Access Point, in the primary account.

The minimal version: two SQL statements and one assertion. No loops, no
try/except, no helper functions. Run this in the PRIMARY Region (Account A).

Every line here is a subset of glue/reference/write_iceberg_mrap.py, which is the
script that actually ran against the live POC. The hardened version adds the
diagnostics and the reasoning; it does not do anything different.

The columns are the POC's source CSV: order_id INT, customer_id STRING,
order_amount INT, order_date STRING, status STRING. Substitute your own -- but
read the comment on the WHERE clause before changing which column it names.
"""
import sys

from awsglue.context import GlueContext
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext

# JOB_NAME is not requested because nothing here calls Job().init(). Glue does
# inject --JOB_NAME into every run, so asking for it would work -- but every OTHER
# name in this list must be set in the job's arguments or getResolvedOptions raises
# before the first line of real work. Ask only for what you use.
args = getResolvedOptions(sys.argv, ["mrap_arn", "database",
                                     "src_table", "tgt_table"])
MRAP_ARN = args["mrap_arn"]   # colon form: arn:aws:s3::<acct>:accesspoint:<alias>.mrap
DB = args["database"]
TGT = args["tgt_table"]

# The SOURCE is read through spark_catalog, the TARGET through poc_catalog.
# poc_catalog is an Iceberg SparkCatalog and can ONLY see Iceberg tables, so
# asking it for the plain CSV source raises TABLE_OR_VIEW_NOT_FOUND -- which is
# indistinguishable from a Lake Formation denial, and sends you granting
# permissions to fix what is actually a catalog mismatch.
SRC = f"spark_catalog.{DB}.{args['src_table']}"
TBL = f"poc_catalog.{DB}.{TGT}"

spark = GlueContext(SparkContext.getOrCreate()).spark_session

# Write four files rather than one, so compaction later has something to do. A
# single-file table makes rewrite_data_files return success having rewritten
# nothing, which reads in the log exactly like working compaction.
#
# Disabling coalescing is what makes the count stick: Adaptive Query Execution
# treats spark.sql.shuffle.partitions as an upper bound it may reduce, and 12 rows
# collapse to a single partition. Re-enabled after the write, because coalescing
# is desirable everywhere except where the partition count is the thing you are
# trying to control.
spark.conf.set("spark.sql.shuffle.partitions", 4)
spark.conf.set("spark.sql.adaptive.coalescePartitions.enabled", "false")

# WHERE order_id IS NOT NULL drops the CSV HEADER, and it is not cosmetic:
# skip.header.line.count is a Hive/Athena table property that Spark's reader DOES
# NOT HONOUR, so the header arrives as an ordinary data row.
#
# It must name a column whose header text FAILS TO CAST. order_id is an INT, so
# the literal "order_id" becomes NULL and the row is dropped. Naming a STRING
# column here -- customer_id, say -- filters nothing: "customer_id" is a perfectly
# good string, the header survives, and a 12-row CSV silently yields 13 records
# that agree with themselves in every count, in both accounts.
spark.sql(f"""
    CREATE OR REPLACE TEMPORARY VIEW src_v AS
    SELECT * FROM {SRC} WHERE order_id IS NOT NULL
    DISTRIBUTE BY order_id
""")

# LOCATION at the MRAP is the whole design. Iceberg records absolute paths and has
# no relative form, so pointing LOCATION here makes every manifest, manifest list
# and data path MRAP-scoped -- which is what lets a replicated copy resolve from
# another Region without rewriting a byte of metadata.
#
# CREATE OR REPLACE, not CREATE TABLE IF NOT EXISTS: IF NOT EXISTS makes a re-run
# a silent no-op, while REPLACE keeps the same table and appends a new metadata
# version, which is the pointer-ADVANCE path the secondary follows. Dropping and
# recreating restarts the metadata counter and resets the metadata log, leaving
# the new table with no lineage in common with what the secondary is pointing at.
#
# The delete/update/merge modes are PINNED rather than left to the default.
# Iceberg defaults all three to copy-on-write today, but that is a fact about
# today's release: merge-on-read would change what the replica's reader must
# support, because under v3 the delete files are Puffin deletion vectors.
#
# Metadata files are kept forever on purpose. The secondary follows this table's
# pointer, and S3 delete markers are NOT replicated -- so files deleted here still
# exist there, and pruning the metadata log here strands the reader.
spark.sql(f"""
    CREATE OR REPLACE TABLE {TBL}
    USING iceberg
    LOCATION 's3://{MRAP_ARN}/{TGT}'
    TBLPROPERTIES (
        'format-version' = '3',
        -- Set to match the deployed script, but be clear about what it does and
        -- does not do HERE: this table is UNPARTITIONED and unsorted, and for
        -- that case Iceberg already resolves the mode to none
        -- (SparkWriteConf.defaultWriteDistributionMode returns NONE when the spec
        -- is unpartitioned; adjustWriteDistributionMode even downgrades an
        -- explicit 'hash' to NONE). So on this table it is a no-op that documents
        -- intent. It starts mattering the moment you add a PARTITIONED BY or a
        -- sort order, because the default then becomes hash/range and Iceberg's
        -- own shuffle would undo the DISTRIBUTE BY above and collapse the four
        -- files back into one.
        'write.distribution-mode' = 'none',
        'write.delete.mode' = 'copy-on-write',
        'write.update.mode' = 'copy-on-write',
        'write.merge.mode' = 'copy-on-write',
        'write.metadata.delete-after-commit.enabled' = 'false'
    )
    AS SELECT * FROM src_v
""")

# Restored HERE, not right after the CREATE VIEW: a temporary view is a lazy plan,
# so nothing shuffles until the CTAS above runs.
spark.conf.set("spark.sql.adaptive.coalescePartitions.enabled", "true")

rows = spark.sql(f"SELECT count(*) c FROM {TBL}").collect()[0]["c"]
files = spark.sql(f"SELECT count(*) c FROM {TBL}.files").collect()[0]["c"]
sample = spark.sql(f"SELECT file_path FROM {TBL}.files LIMIT 1").collect()[0]["file_path"]
print(f"[WRITE] rows={rows} data_files={files}")
print(f"[WRITE] data_file={sample}")

# If this path carries a BUCKET NAME the design is broken by construction: the
# replica would hold metadata pointing at a bucket in the other Region. Better to
# fail here than to discover it during a failover.
assert ":accesspoint" in sample, f"data files are not MRAP-scoped: {sample}"
print("[WRITE] DONE")
