"""
Cross-account phase — write an Iceberg table whose LOCATION is a MRAP that spans
TWO ACCOUNTS, and deliberately land the data as MULTIPLE files.

Two gaps are closed here at once:

1. Cross-account replication. The earlier POC replicated between two buckets that
   Account A owned, so nothing about it was cross-account. This table's MRAP has
   one member bucket in Account A (us-east-1) and one in Account B (us-east-2),
   so the replica is written into a bucket a different account owns.

2. Compaction. The earlier run called rewrite_data_files against a single-file
   table, so min-input-files=2 was never met and the procedure was a silent
   no-op. Writing N files first means compaction has something to compact, and
   the file count before/after is real evidence rather than an absent error.

The table must be CREATED at the new ARN, not moved to it. Iceberg has no
relative paths, so the old MRAP alias is baked into every metadata file of the
existing table; there is no rewriting it in place.
"""
import sys

from awsglue.context import GlueContext
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext

args = getResolvedOptions(
    sys.argv, ["JOB_NAME", "mrap_arn", "database", "src_table", "tgt_table", "num_files"]
)

MRAP_ARN = args["mrap_arn"]
DB = args["database"]
SRC = args["src_table"]
TGT = args["tgt_table"]
NUM_FILES = int(args["num_files"])

sc = SparkContext.getOrCreate()
glueContext = GlueContext(sc)
spark = glueContext.spark_session

print(f"[XACCT] spark={spark.version}")
print(f"[XACCT] mrap={MRAP_ARN}")
print(f"[XACCT] target={DB}.{TGT}  target_file_count={NUM_FILES}")

# CRT must be present or every MRAP call fails at the signer. Assert loudly
# rather than letting the failure surface later as an opaque SDK error.
try:
    sc._jvm.java.lang.Class.forName("software.amazon.awssdk.crt.CRT")
    print("[XACCT] CRT: PRESENT on classpath")
except Exception as exc:  # noqa: BLE001 - diagnostic only
    print(f"[XACCT] CRT: ABSENT ({type(exc).__name__}) -- SigV4A will fail")
    raise

# ---- Read and transform the source, in one SELECT ---------------------------
# The customer_id IS NOT NULL predicate is not cosmetic: Spark ignores the Glue
# table's skip.header.line.count, so without it the CSV HEADER ROW is loaded as
# a data row (with nulls where the numeric casts fail).
#
# Iceberg writes roughly one data file per Spark partition, so the partition
# count controls the file count: a small dataset would otherwise collapse into a
# single file and leave rewrite_data_files with nothing to compact (exactly the
# earlier silent no-op this script exists to fix).
#
# DISTRIBUTE BY IS NOT THE SQL SPELLING OF repartition(N, col), which is what
# this comment used to claim -- and the difference is exactly this script's
# history: the version that produced the blog's 4-file compaction run used
# `repartition(NUM_FILES, col("transaction_id"))`; the rewrite to DISTRIBUTE BY
# would have produced ONE. MEASURED on the live 12-row source in Account A,
# AQE on:
#
#   DISTRIBUTE BY <col>      (hash, no number) -> 1 partition
#   repartition(<col>)       (hash, no number) -> 1 partition
#   repartition(4, <col>)    (hash, EXPLICIT)  -> 4 partitions
#   repartition(4)           (round-robin, ex) -> 4 partitions
#   DISTRIBUTE BY <col>, coalesce OFF          -> 4 partitions
#
# Note the two hash forms land on OPPOSITE sides, so hash-vs-round-robin is not
# the discriminator: an EXPLICIT partition number is. Adaptive Query Execution
# treats spark.sql.shuffle.partitions as an upper bound it may reduce and merges
# small partitions, but leaves a user-specified `repartition(n, ...)` alone.
# DISTRIBUTE BY cannot state that number, so setting shuffle.partitions alone
# does NOT get you N files.
#
# AQE coalescing is disabled only for this write and restored after the INSERT,
# because it is desirable in general -- it is wrong only when the partition
# count IS the thing you are controlling.
spark.conf.set("spark.sql.shuffle.partitions", NUM_FILES)
_aqe_coalesce = spark.conf.get(
    "spark.sql.adaptive.coalescePartitions.enabled", "true")
spark.conf.set("spark.sql.adaptive.coalescePartitions.enabled", "false")
spark.sql(f"""
    CREATE OR REPLACE TEMPORARY VIEW new_data AS
    SELECT CAST(customer_id AS STRING)    AS customer_id,
           CAST(transaction_id AS STRING) AS transaction_id,
           CAST(order_amount AS BIGINT)   AS order_amount,
           UPPER(category)                AS category,
           CAST(txn_ts AS TIMESTAMP)      AS txn_ts,
           CAST(order_amount AS BIGINT) > 10000 AS high_value_flag
    FROM spark_catalog.{DB}.{SRC}
    WHERE customer_id IS NOT NULL
    DISTRIBUTE BY transaction_id
""")
print(f"[XACCT] transformed rows="
      f"{spark.sql('SELECT count(*) c FROM new_data').collect()[0]['c']}")

# ---- Create the table at the CROSS-ACCOUNT MRAP location --------------------
fq = f"poc_catalog.{DB}.{TGT}"
spark.sql(f"DROP TABLE IF EXISTS {fq}")
spark.sql(
    f"""
    CREATE TABLE {fq} (
        customer_id      STRING,
        transaction_id   STRING,
        order_amount     BIGINT,
        category         STRING,
        txn_ts           TIMESTAMP,
        high_value_flag  BOOLEAN
    )
    USING iceberg
    LOCATION 's3://{MRAP_ARN}/{TGT}/'
    TBLPROPERTIES (
        'format-version' = '3',
        'write.distribution-mode' = 'none'
    )
    """
)
print(f"[XACCT] created {fq} at s3://{MRAP_ARN}/{TGT}/")

# write.distribution-mode=none keeps Spark from shuffling everything back into
# one file, which would defeat the multi-file setup above.

spark.sql(f"INSERT INTO {fq} SELECT * FROM new_data")

# Restored HERE, not straight after the CREATE VIEW. A temporary view is a lazy
# plan: nothing shuffles until this INSERT runs, so the config in effect NOW is
# the one that decides the file count. Restoring it earlier reads as correct and
# coalesces anyway.
spark.conf.set("spark.sql.adaptive.coalescePartitions.enabled", _aqe_coalesce)

rows = spark.sql(f"SELECT COUNT(*) c FROM {fq}").collect()[0]["c"]
print(f"[XACCT] rows written={rows}")

# ---- Prove the paths are MRAP-scoped and count the files --------------------
files = spark.sql(f"SELECT file_path, record_count FROM {fq}.files").collect()
print(f"[XACCT] DATA FILE COUNT={len(files)}")
for f in files:
    print(f"[XACCT]   {f['record_count']:>4} rows  {f['file_path']}")
# Loud, because the failure mode is a job that SUCCEEDS: correct rows, correct
# MRAP paths, ONE file -- which makes the compaction step downstream vacuous.
# A hash partitioner may legitimately leave a bucket empty, so warn, don't raise.
if len(files) != NUM_FILES:
    print(f"[XACCT] !! WARNING: asked for {NUM_FILES} data file(s), got "
          f"{len(files)}. If this is 1, AQE coalescing is back on -- see the "
          f"comment above DISTRIBUTE BY; compaction has nothing to compact.")

snaps = spark.sql(f"SELECT snapshot_id, committed_at FROM {fq}.snapshots").collect()
for s in snaps:
    print(f"[XACCT] snapshot {s['snapshot_id']} @ {s['committed_at']}")

print("[XACCT] DONE")
