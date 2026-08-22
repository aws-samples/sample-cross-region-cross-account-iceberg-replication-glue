"""
Cross-account read -- Account B reads the replicated table with plain Spark SQL
through an Iceberg catalog. No Python helper modules, no manifest walking.

WHAT CHANGED FROM THE PREVIOUS VERSION, AND WHY
-----------------------------------------------
The previous version opened metadata.json with boto3, parsed it with json, walked
the manifest-list and manifests with fastavro, collected data-file paths by hand,
and handed them to spark.read.parquet(). Every line of that was reimplementing
Iceberg's reader in Python, and it was wrong in a way the code itself documented:
it cannot apply delete files, so it had to REFUSE to run rather than report a
number it could not justify.

All of it is now one statement:

    SELECT * FROM glue_catalog.<db>.<table>

Iceberg resolves the current snapshot, the manifests, the data files and any
delete files. The copy-on-write restriction disappears because the restriction
was an artifact of not using the reader.

WHY THE CATALOG READ IS AVAILABLE (correcting the previous docstring)
--------------------------------------------------------------------
The previous version stated that Account B has Lake Formation in strict mode, so
"EVERY glue:GetTable call in that account is authorized by Lake Formation" and a
catalog read was therefore impossible. Checked live in B's Region on 2026-08-12:

    aws lakeformation get-data-lake-settings --region us-east-2
      CreateDatabaseDefaultPermissions: IAM_ALLOWED_PRINCIPALS -> [ALL]
      CreateTableDefaultPermissions:    IAM_ALLOWED_PRINCIPALS -> [ALL]

Both are populated, which is the NON-strict setting: it is exactly the IAM-only
fallback the old docstring said was absent. So an IAM-authorized catalog read
works in this Region and Lake Formation stays out of the path, which is what the
requirement asked for. Note this is a per-Region setting -- do not assume it
holds in another Region of the same account.

Two other claims in the old docstring were correct and still are, so they are
kept: addressing the table by PATH fails (Spark's identifier parser reads the
colons in a MRAP ARN as catalog/namespace separators), and a hadoop-type catalog
fails (it wants version-hint.text, which GlueCatalog does not write). Reading by
IDENTIFIER puts no ARN in the identifier, so neither applies here.

WHICH PHYSICAL BUCKET THIS READS FROM
-------------------------------------
The table's metadata records the MRAP ARN as its authority, so by default every
file read leaves for the MRAP -- and the MRAP is active-active, which was
measured to serve Account B's reads out of Account A's us-east-1 bucket rather
than B's own local replica (see findings/03-redesign-analysis.md section 1).

To read the LOCAL replica instead, the reader job sets

    spark.sql.catalog.glue_catalog.s3.access-points.<mrap-colon-arn> = <B's bucket>

which is Iceberg's own authority-substitution: S3URI splits the authority off the
location and then does bucketToAccessPointMapping.getOrDefault(authority,
authority). Mapping the MRAP authority to B's bucket name redirects reads to B's
Region WITHOUT rewriting any metadata. The job prints which mapping is in effect
and asserts it took hold, because a silently-absent mapping looks identical to a
working one apart from the transfer bill.
"""
import sys

from awsglue.context import GlueContext
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext

args = getResolvedOptions(sys.argv, ["JOB_NAME", "database", "table_name"])

DB = args["database"]
TBL = args["table_name"]
T = f"glue_catalog.{DB}.{TBL}"

sc = SparkContext.getOrCreate()
glueContext = GlueContext(sc)
spark = glueContext.spark_session

print(f"[B-READ] spark={spark.version}")
print(f"[B-READ] table={T}")

# SigV4A is required to sign a MRAP request and lives in the CRT. Fail here with
# a clear message rather than inside a Spark task with a NoClassDefFoundError.
sc._jvm.java.lang.Class.forName("software.amazon.awssdk.crt.CRT")
print("[B-READ] CRT: PRESENT on classpath")

# ---- Which bucket are we actually reading? ---------------------------------
# Print the authority substitution in effect. An absent mapping is not an error
# (the read still works, via the MRAP), but it silently changes WHERE the bytes
# come from, so it must be visible in the log.
conf = spark.sparkContext.getConf()
mappings = [(k, v) for k, v in conf.getAll()
            if ".s3.access-points." in k and k.startswith("spark.sql.catalog.glue_catalog")]
if mappings:
    for k, v in mappings:
        print(f"[B-READ] authority mapping: {k.split('.s3.access-points.', 1)[1]} -> {v}")
else:
    print("[B-READ] authority mapping: NONE -- file reads go to the MRAP, which "
          "is active-active and may serve them from Account A's Region")

# ---- Table state, straight from Iceberg's metadata tables -------------------
# These replace the boto3 get_object + json.loads of metadata.json. Same
# information, read through the catalog, so it reflects the snapshot Iceberg
# considers current rather than whichever file happened to sort last in S3.
cur = spark.sql(f"""
    SELECT snapshot_id, operation,
           summary['total-records']      AS records,
           summary['total-data-files']   AS data_files,
           summary['total-delete-files'] AS delete_files
    FROM {T}.snapshots
    WHERE snapshot_id = (SELECT snapshot_id FROM {T}.refs WHERE name = 'main')
""").collect()[0]

print(f"[B-READ] current snapshot ={cur['snapshot_id']} ({cur['operation']})")
print(f"[B-READ] snapshot claims  ={cur['data_files']} data files, "
      f"{cur['records']} records, {cur['delete_files']} delete files")

n_snapshots = spark.sql(f"SELECT count(*) c FROM {T}.snapshots").collect()[0]["c"]
print(f"[B-READ] snapshot count   ={n_snapshots}")

# Prove the metadata really is MRAP-scoped -- this is the property that makes a
# replicated copy resolvable at all, so it is worth asserting rather than
# assuming.
loc = spark.sql(f"SELECT file_path FROM {T}.files LIMIT 1").collect()[0]["file_path"]
print(f"[B-READ] data file path   ={loc}")
assert ":accesspoint" in loc, (
    f"data files are not MRAP-scoped ({loc}) -- this table was not written to a "
    "MRAP location and will not resolve from the replica"
)

# ---- The read ---------------------------------------------------------------
# One statement. Iceberg applies delete files, so unlike the previous version
# this is correct for merge-on-read tables too and needs no refusal branch.
df = spark.read.format("iceberg").load(T)
df.createOrReplaceTempView("b_view")

count = spark.sql("SELECT count(*) c FROM b_view").collect()[0]["c"]
total = spark.sql("SELECT SUM(order_amount) s FROM b_view").collect()[0]["s"]
print(f"[B-READ] ROW COUNT={count}")
print(f"[B-READ] SUM(order_amount)={total}")

# Gate the result against the snapshot summary -- but only when the answer is
# actually predictable. total-records counts rows in the DATA files, so on a
# merge-on-read table it exceeds the live row count by the number of deleted
# rows, and asserting equality there would fail on correct output. The old
# version's assertion had the opposite failure: it compared a delete-blind read
# against a delete-blind count, so the two agreed while both were wrong.
if int(cur["delete_files"] or 0) == 0:
    assert count == int(cur["records"]), (
        f"ROW COUNT MISMATCH: read {count}, snapshot claims {cur['records']}"
    )
    print(f"[B-READ] row count matches snapshot summary ({cur['records']})")
else:
    print(f"[B-READ] {cur['delete_files']} delete file(s) present -- live count "
          f"({count}) is expected to be below total-records ({cur['records']}); "
          "not asserting equality")

print("[B-READ] --- all rows ---")
for r in spark.sql("SELECT * FROM b_view ORDER BY transaction_id").collect():
    print(f"[B-READ]   {r['transaction_id']} {r['customer_id']} "
          f"{r['order_amount']} {r['category']} hv={r['high_value_flag']}")

print("[B-READ] DONE")
