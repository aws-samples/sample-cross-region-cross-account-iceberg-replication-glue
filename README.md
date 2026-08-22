# Cross-Region, Cross-Account Apache Iceberg Replication with AWS Glue 5.1

This repository contains sample code for the AWS Big Data Blog post: *Cross-region, cross-account Apache Iceberg replication with AWS Glue 5.1*.

## Introduction

Organizations with multi-account AWS environments often need to replicate data across regions for compliance while maintaining centralized governance. This solution uses **S3 Multi-Region Access Points (MRAP)** with **AWS Glue 5.1** to replicate Apache Iceberg tables across accounts and regions — delivering ACID MERGE semantics, time-travel queries, and automated table maintenance.

## Architecture

```
    ACCOUNT A / us-east-1 (Primary - WRITE)         ACCOUNT B / us-east-2 (Secondary - READ)
    ───────────────────────────────────────         ─────────────────────────────────────────
    AWS Glue Job (write_iceberg_table.py)           AWS Glue Job (read_replicated_table.py)
         │  CTAS at MRAP ARN                              ▲  Reads from local replica
         ▼                                                │
    S3 Primary Bucket                               S3 Replica Bucket
      transactions/data/*.parquet  ──── CRR ────►     transactions/data/*.parquet
      transactions/metadata/*      ──── CRR ────►     transactions/metadata/*
         │                                                │  S3 Event Notification
         │                                                ▼
    Glue Data Catalog                               PointerSync Lambda
      location = MRAP ARN                                 │  glue:UpdateTable
         │                                                ▼
         └──── S3 Multi-Region Access Point ────►   Glue Data Catalog
               (spans both accounts/regions)          location → replica bucket
```

**How it works:**
1. Account A writes an Iceberg table to an S3 MRAP ARN
2. S3 Cross-Region Replication copies data and metadata to Account B
3. A Lambda in Account B detects new metadata and updates the Glue Data Catalog pointer
4. Account B reads the table locally from its own replica bucket

## Repository Structure

```
.
├── README.md
├── LICENSE
├── CONTRIBUTING.md
├── CODE_OF_CONDUCT.md
├── glue_jobs/
│   ├── write_iceberg_table.py                    # Create Iceberg table at MRAP ARN
│   ├── read_replicated_table.py                  # Read table from Account B replica
│   ├── maintain_table.py                         # Compaction + snapshot expiry
│   ├── cleanup.py                                # Report orphaned bytes (dry run)
│   └── reference/
│       ├── write_with_merge.py                   # MERGE upsert with full diagnostics
│       ├── read_cross_account.py                 # Guarded cross-account reader
│       ├── merge_and_maintain.py                 # Full MERGE + maintenance cycle
│       ├── write_multifile.py                    # Multi-file partitioned write
│       ├── cleanup_orphans.py                    # Safe orphan deletion with guards
│       └── cleanup_orphans_at_scale.py           # S3 Inventory-based cleanup (PB scale)
└── infra/
    ├── verify.sh                                 # End-to-end deployment verification
    └── cfn/
        ├── account_a_primary.yaml                # Account A — bucket, MRAP, CRR, Glue
        └── b-destination.yaml                    # Account B — replica, Lambda, reader
```

## Prerequisites

- **Two AWS accounts** — Account A (primary/write) and Account B (secondary/read)
- **AWS Glue 5.1** available in both regions (Apache Spark 3.5.6, Iceberg 1.10.0)
- **AWS CLI** configured with credentials for both accounts
- **Regions**: us-east-1 (Account A) and us-east-2 (Account B) — configurable via template parameters

## Cost Considerations

This solution creates billable resources:
- AWS Glue jobs (charged per DPU-hour)
- S3 storage in two regions + cross-region data transfer
- S3 Multi-Region Access Point (hourly charge while active)
- Lambda invocations, CloudWatch alarms, Glue Data Catalog

To avoid ongoing costs, follow the [Clean Up](#step-6-clean-up) instructions after testing.

## Deployment

### Step 1: Deploy Account B (Destination)

> ⚠️ **Deploy B first.** S3 rejects a replication rule whose destination bucket does not exist.

```bash
aws cloudformation create-stack \
  --stack-name iceberg-mrap-b \
  --template-body file://infra/cfn/b-destination.yaml \
  --capabilities CAPABILITY_NAMED_IAM \
  --region us-east-2 \
  --parameters \
    ParameterKey=ProjectName,ParameterValue=iceberg-mrap \
    ParameterKey=AccountAAccountId,ParameterValue=<YOUR_ACCOUNT_A_ID> \
    ParameterKey=ReplicatedTableName,ParameterValue=transactions \
    ParameterKey=AlarmEmail,ParameterValue=<YOUR_EMAIL>
```

Wait for `CREATE_COMPLETE` (~3 minutes).

### Step 2: Deploy Account A (Primary)

```bash
aws cloudformation create-stack \
  --stack-name iceberg-mrap-a \
  --template-body file://infra/cfn/account_a_primary.yaml \
  --capabilities CAPABILITY_NAMED_IAM \
  --region us-east-1 \
  --parameters \
    ParameterKey=ProjectName,ParameterValue=iceberg-mrap \
    ParameterKey=AccountBAccountId,ParameterValue=<YOUR_ACCOUNT_B_ID> \
    ParameterKey=AccountBRegion,ParameterValue=us-east-2 \
    ParameterKey=ReplicatedTableName,ParameterValue=transactions
```

Wait for `CREATE_COMPLETE` (~6 minutes).

> **Important:** `ProjectName` and `ReplicatedTableName` must match between both stacks. A mismatch causes silent failure.

### Step 3: Write Data (Account A)

```bash
aws glue start-job-run --job-name iceberg-mrap-write --region us-east-1
```

Creates the `transactions` Iceberg table at the MRAP ARN with sample data.

### Step 4: Read Data (Account B)

After replication completes (1–2 minutes):

```bash
aws glue start-job-run --job-name iceberg-mrap-read --region us-east-2
```

### Step 5: Verify

```bash
LAYOUT=cfn PROJECT_NAME=iceberg-mrap \
  ACCOUNT_A=<YOUR_ACCOUNT_A_ID> ACCOUNT_B=<YOUR_ACCOUNT_B_ID> \
  R1=us-east-1 R2=us-east-2 \
  AWS_PROFILE_B=<ACCOUNT_B_PROFILE> \
  ./infra/verify.sh
```

### Step 6: Clean Up

```bash
# Delete stacks (A first, then B)
aws cloudformation delete-stack --stack-name iceberg-mrap-a --region us-east-1
aws cloudformation delete-stack --stack-name iceberg-mrap-b --region us-east-2

# Delete retained buckets (they survive stack deletion by design)
aws s3 rb s3://<BUCKET_NAME> --force --region <REGION>
```

## Optional: Table Maintenance

| Task | Command |
|------|---------|
| Compaction + snapshot expiry | `aws glue start-job-run --job-name iceberg-mrap-maintain --region us-east-1` |
| Report orphaned bytes (dry run) | `aws glue start-job-run --job-name iceberg-mrap-cleanup-orphans --region us-east-2` |

## Security

If you discover a potential security issue, notify AWS Security via the [vulnerability reporting page](https://aws.amazon.com/security/vulnerability-reporting/). Do not create a public GitHub issue.

## License

This library is licensed under the MIT-0 License. See the [LICENSE](LICENSE) file.

---

*This is sample code for non-production usage. Work with your security and legal teams to meet organizational requirements before deployment.*
