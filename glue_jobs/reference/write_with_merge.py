"""
Phase 3 -- Write an Iceberg table whose LOCATION is an S3 Multi-Region Access
Point, so metadata records MRAP-relative paths and survives replication.

Plain Spark SQL throughout: no pyspark.sql.functions, no DataFrame chaining, no
Python helper modules. The transform is a SELECT, the load is a MERGE, and the
verification is a query against Iceberg's metadata tables.

Phase 0 gate: this job deliberately does NOT add aws-crt jars. The MRAP POC on
Glue 4.0 needed them for SigV4A ("null pointer for s3 signed"). If this job
succeeds unmodified, Glue 5.1 bundles CRT and that workaround is obsolete.
"""
import sys

from awsglue.context import GlueContext
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext

args = getResolvedOptions(sys.argv, ["JOB_NAME", "mrap_arn", "database", "src_table", "tgt_table"])

MRAP_ARN = args["mrap_arn"]
DB = args["database"]
SRC = args["src_table"]
TGT = args["tgt_table"]

sc = SparkContext.getOrCreate()
glueContext = GlueContext(sc)
spark = glueContext.spark_session

print(f"[POC] spark={spark.version}")
print(f"[POC] mrap={MRAP_ARN}")

# Report whether CRT is on the classpath, without depending on it -- that is the
# Phase 0 gate above.
try:
    sc._jvm.java.lang.Class.forName("software.amazon.awssdk.crt.CRT")
    print("[POC] CRT: PRESENT on classpath")
except Exception as exc:  # noqa: BLE001 - diagnostic only
    print(f"[POC] CRT: ABSENT ({type(exc).__name__})")

# ---- Read + transform the source, in one SELECT -----------------------------
# spark_catalog is Glue's own catalog, so the source table is addressable by
# identifier and needs no GlueContext DynamicFrame.
#
# The customer_id IS NOT NULL predicate is not cosmetic: Spark ignores the Glue
# table's skip.header.line.count, so without it the CSV HEADER ROW is loaded as a
# data row (with nulls where the numeric casts fail).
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
""")
print(f"[POC] transformed rows={spark.sql('SELECT count(*) c FROM new_data').collect()[0]['c']}")

# ---- Create the Iceberg table AT THE MRAP LOCATION ---------------------------
# This is the crux of the design. Iceberg does not support relative paths, so
# metadata files embed absolute locations. Pointing LOCATION at the MRAP makes
# those absolute paths MRAP-scoped, which is what lets a replicated copy in the
# secondary Region resolve correctly.
table_location = f"s3://{MRAP_ARN}/{TGT}/"
print(f"[POC] table location={table_location}")

spark.sql(f"""
    CREATE TABLE IF NOT EXISTS poc_catalog.{DB}.{TGT} (
        customer_id     STRING,
        transaction_id  STRING,
        order_amount    BIGINT,
        category        STRING,
        txn_ts          TIMESTAMP,
        high_value_flag BOOLEAN
    )
    USING iceberg
    LOCATION '{table_location}'
    TBLPROPERTIES (
        'format-version' = '3',
        -- Pinned, not left to the default. Iceberg's default for all three modes
        -- is copy-on-write, but "the default is fine" is a statement about
        -- today's release, and a merge-on-read table changes what downstream
        -- readers must support. Under v3 the delete files are PUFFIN deletion
        -- vectors, which an Iceberg 1.7.x reader reports as supported (it says
        -- SUPPORTED_TABLE_FORMAT_VERSION = 3) but cannot actually apply.
        'write.delete.mode' = 'copy-on-write',
        'write.update.mode' = 'copy-on-write',
        'write.merge.mode'  = 'copy-on-write',
        -- Keep every metadata.json. The replica in Account B follows this
        -- table's pointer, and delete markers are NOT replicated, so metadata
        -- files A deletes still exist in B -- leaving B able to reference files
        -- A considers gone. Retaining them keeps both sides consistent.
        'write.metadata.delete-after-commit.enabled' = 'false'
    )
""")
print("[POC] table created/exists")

# ---- ACID MERGE --------------------------------------------------------------
spark.sql(f"""
    MERGE INTO poc_catalog.{DB}.{TGT} t
    USING new_data s
        ON  t.customer_id    = s.customer_id
        AND t.transaction_id = s.transaction_id
    WHEN MATCHED THEN UPDATE SET *
    WHEN NOT MATCHED THEN INSERT *
""")
print("[POC] MERGE committed")

count = spark.sql(f"SELECT count(*) c FROM poc_catalog.{DB}.{TGT}").collect()[0]["c"]
print(f"[POC] table rows after merge={count}")

# ---- Prove metadata records MRAP paths, not bucket paths ---------------------
# If this ever prints a bucket name, replication is broken by construction: the
# replica would hold metadata pointing at a bucket in the other account's Region.
files = spark.sql(f"SELECT file_path FROM poc_catalog.{DB}.{TGT}.files").collect()
print(f"[POC] data file count={len(files)}")
for r in files[:5]:
    print(f"[POC] data_file={r['file_path']}")
assert all(":accesspoint" in r["file_path"] for r in files), \
    "data files are NOT MRAP-scoped -- the replica will not resolve"

for r in spark.sql(f"""
    SELECT snapshot_id, operation, manifest_list
    FROM poc_catalog.{DB}.{TGT}.snapshots ORDER BY committed_at
""").collect():
    print(f"[POC] snapshot={r['snapshot_id']} op={r['operation']}")
    print(f"[POC] manifest_list={r['manifest_list']}")

print("[POC] DONE")
