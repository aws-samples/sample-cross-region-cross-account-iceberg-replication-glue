"""
Cross-region, cross-account Apache Iceberg replication with AWS Glue 5.1.

This sample demonstrates how to replicate an Iceberg table from one AWS account
to a cross-account S3 bucket in a different region using ACID MERGE semantics.

Source: Account A AWS Glue Data Catalog (eu-west-1), table finance.transactions
Target: Account A AWS Glue Data Catalog (eu-west-1), table finance.orders
        Account B Amazon S3 bucket (eu-north-1) for Parquet data files

This is sample code for non-production usage. You should work with your security
and legal teams to meet your organizational security, regulatory and compliance
requirements before deployment.
"""
import sys
from awsglue.transforms import *
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, current_date, upper, round as spark_round, when, lit
)
from datetime import datetime, timedelta

args = getResolvedOptions(sys.argv, ['JOB_NAME'])

# --- Configuration ---
# Replace these values with your actual resource identifiers
TARGET_S3_BUCKET = "iceberg-target-bucket-<ACCOUNT-B>-eu-north-1"
TARGET_S3_PATH = f"s3://{TARGET_S3_BUCKET}/finance/orders/"
SOURCE_DATABASE = "finance"
SOURCE_TABLE = "transactions"
TARGET_DATABASE = "finance"
TARGET_TABLE = "orders"

# Fully qualified table references (internal constants, not user input)
TARGET_FQN = f"glue_catalog.{TARGET_DATABASE}.{TARGET_TABLE}"  # nosec B608

# --- Spark Session: cross-region Iceberg catalog configuration ---
spark = (
    SparkSession.builder
    .config("spark.sql.catalog.glue_catalog",
            "org.apache.iceberg.spark.SparkCatalog")
    .config("spark.sql.catalog.glue_catalog.catalog-impl",
            "org.apache.iceberg.aws.glue.GlueCatalog")
    .config("spark.sql.catalog.glue_catalog.s3.region",
            "eu-north-1")
    .config("spark.sql.catalog.glue_catalog.glue.region",
            "eu-west-1")
    .config("spark.sql.catalog.glue_catalog.s3.path-style-access",
            "true")
    .config("spark.sql.catalog.glue_catalog.s3.cross-region-access-enabled",
            "true")
    .config("spark.sql.extensions",
            "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
    .getOrCreate()
)
glueContext = GlueContext(SparkContext.getOrCreate())


# --- Step 1: Read source from Account A Glue Catalog ---
source_df = (
    glueContext
    .create_data_frame
    .from_catalog(database=SOURCE_DATABASE, table_name=SOURCE_TABLE)
)
print(f"Source record count: {source_df.count()}")


# --- Step 2: Transformations ---
pipeline_df = (
    source_df
    .select(
        col("customer_id").cast("string").alias("customer_id"),
        col("order_amount").cast("bigint").alias("order_amount"),
        upper(col("category")).alias("category"),
        col("transaction_id").alias("transaction_id"),
        current_date().alias("order_date"),
    )
    .withColumn("order_amount_rounded", spark_round(col("order_amount"), -2))
    .withColumn(
        "high_value_flag",
        when(col("order_amount") > 10000, lit(True)).otherwise(lit(False))
    )
    .filter(col("customer_id").isNotNull())
)
pipeline_df.createOrReplaceTempView("new_data")
print("Transformations applied.")


# --- Step 3: Create target Iceberg table (idempotent) ---
spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {TARGET_FQN} (
        customer_id          STRING,
        order_amount         BIGINT,
        category             STRING,
        transaction_id       STRING,
        order_date           DATE,
        order_amount_rounded BIGINT,
        high_value_flag      BOOLEAN
    )
    USING iceberg
    LOCATION '{TARGET_S3_PATH}'
    TBLPROPERTIES (
        'format-version' = '3'
    )
""")  # nosec B608 - interpolates internal constants only
print("Target Iceberg table ready.")


# --- Step 4: ACID MERGE (upsert) ---
print("Record count BEFORE merge:")
spark.sql(
    f"SELECT COUNT(*) AS record_count FROM {TARGET_FQN}"  # nosec B608
).show()

spark.sql(f"""
    MERGE INTO {TARGET_FQN} t
    USING new_data s
        ON  t.customer_id    = s.customer_id
        AND t.transaction_id = s.transaction_id
    WHEN MATCHED THEN UPDATE SET *
    WHEN NOT MATCHED THEN INSERT *
""")  # nosec B608

print("MERGE completed. Record count AFTER merge:")
spark.sql(
    f"SELECT COUNT(*) AS record_count FROM {TARGET_FQN}"  # nosec B608
).show()


# --- Step 5: Time-travel validation ---
spark.sql(f"""
    SELECT *
    FROM {TARGET_FQN}
    FOR TIMESTAMP AS OF (current_timestamp() - INTERVAL '10' MINUTE)
    LIMIT 5
""").show()  # nosec B608

spark.sql(f"""
    SELECT snapshot_id, committed_at, operation, summary
    FROM {TARGET_FQN}.snapshots
    ORDER BY committed_at DESC
    LIMIT 10
""").show(truncate=False)  # nosec B608


# --- Step 6: Manual table maintenance ---
# AWS Glue managed optimization does NOT support cross-account or
# cross-region Iceberg tables. Run these procedures manually.

# 6a: Compact small files
spark.sql(f"""
    CALL glue_catalog.system.rewrite_data_files(
        table   => '{TARGET_DATABASE}.{TARGET_TABLE}',
        strategy => 'binpack',
        options  => map(
            'rewrite-all',            'true',
            'target-file-size-bytes', '134217728'
        )
    )
""")  # nosec B608

# 6b: Expire old snapshots (retain 7 days)
retention_cutoff = datetime.now() - timedelta(days=7)
cutoff_str = retention_cutoff.strftime('%Y-%m-%d %H:%M:%S')

spark.sql(f"""
    CALL glue_catalog.system.expire_snapshots(
        table       => '{TARGET_DATABASE}.{TARGET_TABLE}',
        older_than  => TIMESTAMP '{cutoff_str}',
        retain_last => 10
    )
""")  # nosec B608

# 6c: Remove orphan files (3-day safety buffer)
orphan_cutoff = datetime.now() - timedelta(days=3)
orphan_str = orphan_cutoff.strftime('%Y-%m-%d %H:%M:%S')

spark.sql(f"""
    CALL glue_catalog.system.remove_orphan_files(
        table      => '{TARGET_DATABASE}.{TARGET_TABLE}',
        older_than => TIMESTAMP '{orphan_str}'
    )
""")  # nosec B608

print("Cross-region Iceberg pipeline completed.")
