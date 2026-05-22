# Cross-region, cross-account Apache Iceberg replication with AWS Glue 5.1

This repository contains sample code for the AWS Big Data Blog post: *Cross-region, cross-account Apache Iceberg replication with AWS Glue 5.1*.

## Introduction

Organizations with multi-account AWS environments often need to store data in a specific geographic region for compliance while maintaining centralized governance from a different region. This sample solves that problem by configuring an AWS Glue 5.1 job to replicate Apache Iceberg tables across AWS accounts and regions with ACID MERGE semantics, time-travel queries, and manual table maintenance procedures.

**Architecture:**
- Source and target table metadata: Account A AWS Glue Data Catalog (eu-west-1)
- Source data files: Account A Amazon S3 bucket (eu-west-1)
- Target data files: Account B Amazon S3 bucket (eu-north-1)

## Repository structure

```
.
├── README.md
├── LICENSE
├── glue_job/
│   └── iceberg_cross_region_replication.py   # Complete AWS Glue 5.1 PySpark job
├── iam/
│   ├── account_a_execution_role_policy.json  # AWS Identity and Access Management (IAM) policy for Account A AWS Glue role
│   └── account_b_bucket_policy.json          # Amazon S3 bucket policy for Account B
└── ddl/
    └── source_table_athena.sql               # Amazon Athena DDL for source Iceberg table
```

## Prerequisites

- AWS Glue 5.1 (Apache Spark 3.5.6, Iceberg 1.10.0)
- Two AWS accounts (Account A for compute and catalog, Account B for target Amazon S3 storage)
- AWS Identity and Access Management (IAM) permissions configured per the policies in the `iam/` directory
- Source Iceberg table created per the DDL in `ddl/source_table_athena.sql`

## Cost considerations

This solution creates billable resources including AWS Glue jobs (charged per DPU-hour), Amazon S3 storage in two regions, AWS Glue Data Catalog tables, and Amazon Athena queries. Cross-region data transfer between eu-west-1 and eu-north-1 incurs additional charges. To avoid ongoing costs, follow the Clean up instructions after testing.

## Deployment

Follow these steps to deploy the cross-region replication solution. Complete the infrastructure setup first, then create the source table and configure the AWS Glue job.

### 0. Set up infrastructure

1. In Account A (eu-west-1), create an Amazon S3 bucket for source data (or use an existing bucket).
2. In Account B (eu-north-1), create an Amazon S3 bucket for target data.
3. Apply the bucket policy from `iam/account_b_bucket_policy.json` to the Account B bucket.
4. In the bucket policy, replace `<ACCOUNT-A-ID>` with your Account A ID.
5. In Account A, confirm the AWS Glue Data Catalog is enabled in eu-west-1.
6. Create a database named `finance`.

### 1. Create the source table

1. Open the Amazon Athena console in Account A (eu-west-1).
2. Navigate to the Query Editor.
3. Paste the contents of `ddl/source_table_athena.sql`.
4. Choose **Run**.

This creates the `finance.transactions` Iceberg table and inserts 15 sample records.

### 2. Configure IAM

In Account A, create an AWS Identity and Access Management (IAM) role for AWS Glue (or update an existing role) with the policy from `iam/account_a_execution_role_policy.json`. Replace the following placeholders with your values:
- `<ACCOUNT-A-ID>` — your Account A AWS account ID
- `<ACCOUNT-B>` — your Account B AWS account ID (used in the target bucket name)

### 3. Create the AWS Glue job

1. Open the AWS Glue console in Account A (eu-west-1).
2. Choose **Jobs** > **Create job** > **Spark script editor**.
3. Paste the contents of `glue_job/iceberg_cross_region_replication.py`.
4. Set **Glue version** to **5.1**.
5. Under **Job parameters**, add `--datalake-formats` with value `iceberg`.
6. Assign the IAM role created in step 2.
7. Update the configuration constants at the top of the script with your actual bucket names.

### 4. Run the job

Choose **Run** in the AWS Glue console. The job reads from the source table, applies transformations, creates the target Iceberg table, and performs an ACID MERGE.

### 5. Verify the replication

1. In the AWS Glue console, confirm the job run status shows **Succeeded**.
2. In Amazon Athena (Account A), query the target table: `SELECT * FROM finance.orders LIMIT 10`.
3. Check the Account B Amazon S3 bucket (eu-north-1) to verify Parquet data files were created under `finance/orders/`.
4. Review Amazon CloudWatch Logs for the job execution to confirm no errors occurred.

## Clean up

To avoid incurring ongoing charges, delete the resources you created.

**Warning**: Before deleting Amazon S3 objects, verify you are deleting only the objects created by this sample to avoid data loss.

1. In the AWS Glue console (Account A), select the job.
2. Choose **Delete**.
3. In Amazon Athena, run `DROP TABLE finance.orders`.
4. In Amazon Athena, run `DROP TABLE finance.transactions`.
5. In the Amazon S3 console or using `aws s3 ls s3://your-source-bucket/finance/transactions/`, list all objects under the path.
6. Confirm that only objects with paths matching `finance/transactions/data/*.parquet` and `finance/transactions/metadata/*.json` are present. If you see other objects or folders, do not proceed with deletion.
7. Delete objects under `finance/transactions/` by running `aws s3 rm s3://your-source-bucket/finance/transactions/ --recursive`.
8. In the Amazon S3 console or using `aws s3 ls s3://your-target-bucket/finance/orders/`, list all objects under the path.
9. Confirm that only objects with paths matching `finance/orders/data/*.parquet` and `finance/orders/metadata/*.json` are present. If you see other objects or folders, do not proceed with deletion.
10. Delete objects under `finance/orders/` by running `aws s3 rm s3://your-target-bucket/finance/orders/ --recursive`.
11. If you created the Amazon S3 buckets specifically for this sample, delete the Account A source bucket.
12. If you created the Account B Amazon S3 bucket specifically for this sample, delete the Account B target bucket.
13. In the AWS Glue console, delete the `finance` database if it was created for this sample.
14. If you updated an existing IAM role, remove only the inline policy added for this sample.
15. If you created a new IAM role for this sample, delete the role.
16. If the Account B bucket had an existing policy, remove only the cross-account statement added in step 0.3.
17. If the Account B bucket had no prior policy, delete the bucket policy entirely.

## Conclusion

This sample demonstrates a production-ready pattern for replicating Apache Iceberg tables across AWS accounts and regions using AWS Glue 5.1. The approach provides ACID MERGE semantics, time-travel queries for audit compliance, and Iceberg format version 3.0 features including deletion vectors and row lineage. For detailed implementation guidance, architecture decisions, and comparison with Amazon S3 Tables replication, refer to the accompanying blog post.

## Security

If you discover a potential security issue in this project, we ask that you notify AWS Security via our [vulnerability reporting page](https://aws.amazon.com/security/vulnerability-reporting/). Do not create a public GitHub issue.

## License

This library is licensed under the MIT-0 License. See the LICENSE file.

---

*This is sample code for non-production usage. You should work with your security and legal teams to meet your organizational security, regulatory and compliance requirements before deployment.*
