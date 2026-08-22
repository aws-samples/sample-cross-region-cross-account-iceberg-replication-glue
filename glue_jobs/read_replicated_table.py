"""Read the replicated table from the SECONDARY account, through the catalog.

One SELECT -- Iceberg resolves the current snapshot, the manifests, the data files
and any delete files. There is no manifest walking to do by hand.

The hardened version, which prints the snapshot summary and gates the row count
against it, is glue/reference/read_xacct_from_b.py.
"""
import sys

from awsglue.context import GlueContext
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext

args = getResolvedOptions(sys.argv, ["database", "table_name"])
T = f"glue_catalog.{args['database']}.{args['table_name']}"

spark = GlueContext(SparkContext.getOrCreate()).spark_session

# The replica bucket arrives as a Spark conf, not a job argument, because the
# authority mapping below is a Spark catalog setting and this keeps both halves of
# it in the same place: --conf spark.iceberg.poc.replicaBucket=<bucket>
BUCKET = spark.conf.get("spark.iceberg.poc.replicaBucket")

# SigV4A signs MRAP requests and lives in the CRT. Fail here with a clear message
# rather than inside a Spark task with a NoClassDefFoundError that names signing.
spark.sparkContext._jvm.java.lang.Class.forName("software.amazon.awssdk.crt.CRT")
print("[READ] CRT present")

# READ THE LOCAL REPLICA, NOT THE OTHER REGION. This block is four lines and it is
# the difference between a meaningful test and a meaningless one.
#
# MEASURED on the live POC: without it, this account's reads were served from the
# PRIMARY account's bucket in the other Region. Every path inside the replicated
# metadata carries the MRAP as its authority, and the MRAP is active-active -- so
# S3 routes by proximity rather than to the caller's own member, and following the
# metadata means leaving the Region. A green run then shows only that this account
# can reach the primary, which is exactly what will not be true during the failure
# the replica exists for.
#
# The fix rewrites no metadata: Iceberg resolves an authority through
# bucketToAccessPointMapping.getOrDefault(authority, authority), so mapping the
# MRAP authority to this bucket redirects the reads locally. It must be set BEFORE
# the first reference to glue_catalog, because Spark instantiates a v2 catalog
# lazily and reads the conf at that moment -- which is why the table location is
# fetched through spark.sql on the Glue catalog rather than through glue_catalog.
LOC = spark.sql(f"DESCRIBE TABLE EXTENDED {T}") \
           .filter("col_name = 'Location'").collect()[0]["data_type"]
AUTHORITY = LOC.split("://", 1)[1].split("/", 1)[0]
print(f"[READ] table location authority={AUTHORITY}")

# Guarded, not unconditional. Mapping a bucket name to itself would be a harmless
# no-op that prints a reassuring line -- and a table whose paths are NOT
# MRAP-scoped is the design being broken, which should look different in the log.
#
# CORRECTED 2026-08-17. This used to print "[READ] LOCAL READ:", and seven
# documents in this repo went on to quote that line as evidence the read had been
# redirected to the local bucket. It is not evidence of that. Spark caches the v2
# catalog on first reference and Iceberg freezes bucketToAccessPointMapping in a
# final field, so the conf write below lands too late to affect routing: a mutant
# pointing it at a bucket that has never existed read all 84,696,183 rows with
# zero NoSuchBucket in either log group (findings/04-adversarial-review.md, 12af).
# What the line CAN prove is that the value was stored, so that is all it now
# says. Availability is unaffected -- reads succeed over the MRAP -- but they are
# not local, and they pay cross-Region transfer. Reordering the conf write so it
# lands before the first glue_catalog reference is a separate, unproven change.
if ":accesspoint" in AUTHORITY:
    KEY = f"spark.sql.catalog.glue_catalog.s3.access-points.{AUTHORITY}"
    spark.conf.set(KEY, BUCKET)
    print(f"[READ] authority mapping STORED (a conf write, NOT proof the read went "
          f"local -- measured decorative, 12af): {AUTHORITY} -> {BUCKET}")
    assert spark.conf.get(KEY) == BUCKET, (
        "the authority mapping was not even stored in the Spark conf -- routing is "
        "unaffected either way, but this is the ordering 12af analysed")
else:
    print(f"[READ] location is not MRAP-scoped; no mapping applied")

count = spark.sql(f"SELECT count(*) c FROM {T}").collect()[0]["c"]
snap = spark.sql(
    f"SELECT snapshot_id FROM {T}.refs WHERE name = 'main'").collect()[0]["snapshot_id"]
path = spark.sql(f"SELECT file_path FROM {T}.files LIMIT 1").collect()[0]["file_path"]

print(f"[READ] rows={count}")
print(f"[READ] current snapshot={snap}")
print(f"[READ] data_file={path}")

# The property that makes a replicated copy resolvable at all -- worth asserting.
assert ":accesspoint" in path, f"data files are not MRAP-scoped: {path}"
print("[READ] DONE")
