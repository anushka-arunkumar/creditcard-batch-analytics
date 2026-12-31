# Credit Card Batch Analytics Pipeline

## 1. Project Overview

This project implements a cloud-based credit card transaction batch processing pipeline using Google Cloud Platform (GCP), Apache Spark (PySpark), and Apache Airflow.

The pipeline ingests transaction JSON files from Google Cloud Storage (GCS), performs file-level and record-level validation, applies data quality checks, and enriches valid transactions with cardholder information before loading the processed data into the Silver layer in BigQuery.

The pipeline also incorporates transaction rejection handling, duplicate detection, file-level processing audits using Cloud SQL (PostgreSQL), and recovery mechanisms to handle failures during different stages of processing.

Apache Airflow orchestrates the daily batch workflow, while Dataproc Serverless executes the PySpark processing jobs.

**Current implementation:** The ingestion and Silver layer processing workflow is implemented. Gold layer development and additional enhancements are planned for future iterations.

---

## 2. Architecture Diagram

The following diagram represents the currently implemented pipeline architecture.

```mermaid
flowchart TD
    A["Upstream Transaction Files"] --> B["Google Cloud Storage<br/>transactions/"]

    B --> C["Apache Airflow DAG"]
    C --> D["Discover Incoming Files"]
    D --> E["Check for Available Files"]
    E --> F["Dataproc Serverless"]

    F --> G["Python Main Processing"]
    G --> H["File-Level Validation"]
    H --> I["PySpark Processing"]

    I --> J["Record-Level Schema Validation"]
    J --> K["Data Quality Checks"]
    K --> L["Silver Layer Transformations"]

    L --> M["BigQuery<br/>silver_transactions"]

    J --> N["Transaction Rejections"]
    K --> N
    N --> O["BigQuery<br/>transaction_rejections"]

    G --> P["Cloud SQL PostgreSQL<br/>File Processing Audit"]
    M --> P
    O --> P

    P --> Q["Audit Status and Recovery"]

    G --> R["GCS File Management"]
    R --> S["Archived Folder"]
    R --> T["Failed Folder"]
    R --> U["Rejected Folder"]
    R --> V["Duplicates Folder"]

    W["BigQuery<br/>cardholders"] --> L
```

**Architecture explanation:**

1. Transaction JSON files are uploaded to the incoming GCS transactions folder.
2. Airflow discovers incoming files and checks whether any files are available for processing.
3. Dataproc Serverless executes the PySpark application.
4. File-level validation checks the incoming files before transaction processing.
5. PySpark performs record-level schema validation and data quality checks.
6. Valid transactions are transformed and enriched with cardholder information.
7. Processed transactions and rejected transaction records are loaded into their respective BigQuery tables.
8. Cloud SQL PostgreSQL maintains file-level processing audit information and checkpoints.
9. Based on the processing outcome, files are archived, moved to failed/rejected folders, or identified as duplicates.

---

## 3. Technology Stack

| Technology | Purpose |
|---|---|
| Python | Application logic and processing control |
| PySpark | Distributed transaction processing and data transformations |
| Apache Spark | Data processing engine |
| Apache Airflow | Workflow orchestration and scheduling |
| Google Cloud Storage (GCS) | Transaction file ingestion and file management |
| Google Cloud Dataproc Serverless | Serverless execution of PySpark jobs |
| Google BigQuery | Storage of cardholder, Silver transaction and rejection data |
| Cloud SQL (PostgreSQL) | File processing audit management and recovery checkpoints |
| Google Secret Manager | Secure storage and retrieval of database credentials |
| Docker | Custom runtime container image |
| Artifact Registry | Storage of the custom container image |
| Git and GitHub | Source code version control |

---

## 4. GCS Ingestion and File Handling

### 4.1 Transaction File Ingestion

The upstream system uploads transaction JSON files to the following GCS location:

```text
gs://creditcard-batch-analytics-gcs/transactions/
```

The pipeline processes files following a predefined naming convention.

**File naming convention:**

```text
transactions_<file_id>_<transaction_date>.json
```

Example:

```text
transactions_44089c7d8f2753ce_20261231.json
```

**File naming rules:**

- `file_id` must be a 16-character hexadecimal identifier.
- `transaction_date` must follow the `YYYYMMDD` format.
- The complete filename must match the configured naming pattern.

### 4.2 File-Level Validation

Before processing transaction records, the pipeline performs file-level validation.

The following checks are performed:

1. Validate the GCS file path format.
2. Verify that the file exists.
3. Check that the file is not empty.
4. Verify that the file is readable.
5. Validate JSON syntax.
6. Verify that the top-level JSON structure is a non-empty array.

Files failing filename or file-level validation are not processed further.

### 4.3 GCS File Management

Based on the processing outcome, files are moved to the appropriate GCS folders.

| Folder | Purpose |
|---|---|
| `transactions/` | Incoming transaction files waiting for processing |
| `archived/` | Successfully processed files |
| `failed/` | Files associated with processing failures |
| `rejected/` | Files rejected during filename or file-level validation |
| `duplicates/` | Files identified as previously processed successfully |

File movement is performed using GCS operations that copy the file to the destination and delete the original after a successful copy. Existing destination files are not overwritten.

---

## 5. Data Quality and Transformations

The pipeline applies multiple validation and transformation steps before loading records into the Silver layer.

### 5.1 Record-Level Schema Validation

Each transaction record is validated against the expected transaction structure.

The following validations are implemented:

- Required columns must be present.
- Missing columns are added with the expected data types and NULL values.
- `transaction_id` must follow the expected identifier pattern.
- `cardholder_id` must follow the expected identifier pattern.
- `merchant_id` must follow the expected identifier pattern.
- `file_id` must contain exactly 16 hexadecimal characters.
- The `file_id` embedded in `transaction_id` must match the record's `file_id`.
- `transaction_status` must contain an allowed value: `SUCCESS`, `PENDING`, or `FAILED`.
- Currency values must contain exactly three characters.
- `transaction_amount` must not be NULL or NaN and must be at least 0.01.
- `transaction_timestamp` must be parseable as a valid timestamp.

Records failing these validations are rejected with the reason:

```text
SCHEMA_VALIDATION_FAILED
```

Detailed validation information is captured in the rejection details.

### 5.2 Data Quality Checks

After record-level schema validation, the pipeline applies the following data quality checks.

| Data Quality Check | Description | Rejection Reason |
|---|---|---|
| Intra-batch deduplication | Identifies duplicate transaction IDs within the same input batch. | `INTRA_BATCH_DUPLICATE` |
| Timestamp validation | Rejects invalid or future transaction timestamps. | `INVALID_OR_FUTURE_TIMESTAMP` |
| Orphaned cardholder validation | Identifies transactions whose cardholder ID does not exist in the cardholder reference data. | `ORPHANED_CARDHOLDER_ID` |
| Currency validation | Ensures transaction currency matches the cardholder's preferred currency. | `CURRENCY_MISMATCH` |
| Historical duplicate detection | Identifies transaction IDs that already exist in the Silver transaction table. | `HISTORICAL_DUPLICATE` |

All rejected transaction records are consolidated and loaded into the BigQuery rejection table.

### 5.3 Silver Layer Transformations

Valid transaction records are transformed and enriched before being loaded into BigQuery.

The following transformations are implemented:

1. **Transaction categorization**

   Transactions are categorized based on transaction amount:

   | Transaction Amount | Category |
   |---|---|
   | Less than or equal to 100 | Low |
   | Greater than 100 and less than or equal to 500 | Medium |
   | Greater than 500 | High |

2. **Timestamp standardization**

   Transaction timestamps are normalized into a consistent timestamp representation.

3. **Merchant information**

   Merchant name and merchant location are combined to create a consolidated `merchant_info` field.

4. **Cardholder enrichment**

   Valid transaction records are joined with cardholder reference data from BigQuery.

5. **Reward points calculation**

   Updated reward points are calculated using the following business logic:

   ```python
   updated_reward_points = reward_points + round(transaction_amount / 10)
   ```

6. **Historical duplicate prevention**

   Transaction IDs already available in the Silver table are excluded from new Silver transaction inserts.

The resulting dataset is loaded into the BigQuery Silver transaction table.

---

## 6. Duplicate Handling

The pipeline implements duplicate handling at both the file level and transaction level.

### 6.1 File-Level Duplicate Handling

File processing status is maintained in the Cloud SQL audit table.

The latest audit status for a given `file_id` is checked before processing.

| Existing Audit Status | Action |
|---|---|
| `SUCCESS` | File is identified as a duplicate and moved to the duplicates folder. |
| `FAILED` | A fresh processing attempt is initiated with a new audit record. |
| `STARTED` | Recovery logic checks whether transaction loading was completed before the failure. |
| `TRANSACTIONS_LOADED` | Silver loading is skipped and processing resumes from rejection handling. |
| `TRANSACTION_REJECTIONS_LOADED` | Remaining processing is skipped and the audit is marked successful. |

### 6.2 Transaction-Level Duplicate Handling

Two types of transaction-level duplicate checks are implemented:

- **Intra-batch duplicates:** Duplicate transaction IDs within the same input batch are identified and rejected.
- **Historical duplicates:** Transaction IDs already present in the BigQuery Silver table are excluded from new inserts and recorded as rejected transactions.

This prevents duplicate transaction records from being inserted into the Silver layer.

---

## 7. Rejection Handling

The pipeline maintains a separate BigQuery table for rejected transaction records.

Rejected transactions are identified during record-level schema validation and data quality checks.

The following rejection reasons are implemented:

| Rejection Reason | Description |
|---|---|
| `SCHEMA_VALIDATION_FAILED` | Transaction record fails schema or field-level validation. |
| `INTRA_BATCH_DUPLICATE` | Duplicate transaction ID within the same batch. |
| `INVALID_OR_FUTURE_TIMESTAMP` | Transaction timestamp is invalid or in the future. |
| `ORPHANED_CARDHOLDER_ID` | Cardholder ID does not exist in the cardholder reference data. |
| `CURRENCY_MISMATCH` | Transaction currency does not match preferred cardholder currency. |
| `HISTORICAL_DUPLICATE` | Transaction ID already exists in the Silver transaction table. |
| `NOT_LOADED_DURING_PREVIOUS_ATTEMPT` | Transaction was not found in the Silver table during recovery reconciliation. |

### Idempotent Rejection Loading

The pipeline implements idempotent rejection loading.

Before inserting rejected transactions into BigQuery, existing transaction IDs are checked. Records already present in the rejection table are excluded from the new insert.

This prevents duplicate rejection records during recovery or subsequent processing attempts.

**Note:** File-level validation failures are handled separately and moved to the GCS `rejected/` folder. Transaction-level rejections are stored in the BigQuery `transaction_rejections` table.

---

## 8. Audit Management and Recovery

### 8.1 Audit Management

File-level processing information is maintained in a PostgreSQL audit table named:

```text
file_processing_audit
```

The audit table is hosted in Cloud SQL PostgreSQL.

The audit mechanism tracks:

- Audit ID
- File ID
- File name
- Processing status
- Processing start time
- Processing end time
- Records read
- Records processed
- Records rejected
- Error message

### 8.2 Audit Status Lifecycle

The pipeline uses the following processing statuses:

```mermaid
flowchart TD
    A["STARTED"] -->|"Transaction load completed<br/>and checkpoint updated"| B["TRANSACTIONS_LOADED"]

    A -->|"Processing failed and<br/>transaction load not completed"| E["FAILED"]

    A -.->|"Ambiguous transaction-load outcome<br/>Preserve file and audit"| A

    B -->|"Rejection loading completed<br/>and checkpoint updated"| C["TRANSACTION_REJECTIONS_LOADED"]

    B -.->|"Rejection loading or checkpoint<br/>update fails: preserve current status"| B

    C -->|"Final SUCCESS audit update completed"| D["SUCCESS"]

    C -.->|"SUCCESS audit update fails:<br/>preserve current status"| C

    E -->|"Next processing attempt:<br/>create a new audit record"| F["Fresh Processing Attempt"]

    F --> A

    A -.->|"Next attempt: reconcile against BigQuery"| G{"Transactions already loaded?"}

    G -->|"Yes"| B
    G -->|"No"| A
```
Solid arrows represent successful processing or confirmed failure transitions. Dashed arrows represent recovery or checkpoint-preservation behaviour.

The intermediate statuses act as processing checkpoints and support recovery after failures.

### 8.3 Recovery Mechanism

The pipeline implements checkpoint-based recovery to avoid unnecessarily repeating completed processing stages.

| Audit Status | Recovery Behaviour |
|---|---|
| `STARTED` | Checks BigQuery for transactions associated with the file ID. If transactions were already loaded, processing resumes from rejection handling. Otherwise, normal processing is restarted. |
| `TRANSACTIONS_LOADED` | Skips Silver transaction loading and resumes rejection processing. |
| `TRANSACTION_REJECTIONS_LOADED` | Skips both transaction and rejection loading and marks the audit as `SUCCESS`. |
| `FAILED` | Initiates a fresh processing attempt with a new audit record. |
| `SUCCESS` | Identifies the file as already processed successfully. |

---

## 9. Airflow Orchestration

Apache Airflow is used to orchestrate the daily transaction processing workflow.

The DAG is named:

```text
credit_card_transactions_dag
```

### 9.1 DAG Workflow

The DAG consists of three main tasks.

| Task | Operator | Responsibility |
|---|---|---|
| `list_incoming_transaction_files` | PythonOperator | Lists incoming transaction files from the GCS transactions folder and passes the file URIs through XCom. |
| `check_valid_transaction_files` | ShortCircuitOperator | Checks whether any incoming files are available. Stops downstream execution when no files are found. |
| `process_cc_transactions` | DataprocCreateBatchOperator | Submits the PySpark application to Dataproc Serverless for transaction processing. |

### 9.2 Execution Configuration

| Configuration | Value |
|---|---|
| DAG ID | `credit_card_transactions_dag` |
| Schedule | `0 16 * * *` |
| Execution frequency | Daily |
| Schedule timezone | UTC |
| Catchup | False |
| Maximum active runs | 1 |
| Automatic retries | 0 |
| Execution platform | Dataproc Serverless |
| Spark runtime version | 3.0 |

The DAG is configured to execute daily at 16:00 UTC (4:00 PM UTC).

Automatic Airflow retries are disabled (`retries=0`). Failed files can be processed again through the implemented application-level audit and recovery mechanisms.

### 9.3 Processing Multiple Files

The DAG discovers incoming files and passes their GCS URIs to the PySpark application.

The application processes files individually.

A file-level processing failure is logged without stopping the processing of subsequent files.

---

## 10. BigQuery Tables

BigQuery is used to store cardholder reference data, processed Silver transactions, and rejected transaction records.

The project uses the following tables:

| Table Name | Purpose |
|---|---|
| `cardholders` | Source reference table containing cardholder information used for transaction enrichment and validation. |
| `silver_transactions` | Stores validated, deduplicated, standardized and enriched transaction records. |
| `transaction_rejections` | Stores transaction records rejected during schema validation and data quality checks. |

**BigQuery dataset:**

```text
creditcard_batch_analytics_bq
```

The Silver transaction table is the primary output of the currently implemented processing pipeline.

File-level processing audit information is maintained separately in Cloud SQL PostgreSQL rather than BigQuery.

---

## 11. GCS Folder Structure

The GCS bucket is organized to separate incoming files, successfully processed files, failed files, rejected files, duplicate files and processing scripts.

```text
creditcard-batch-analytics-gcs/
│
├── transactions/
│   └── transactions_<file_id>_<date>.json
│
├── archived/
│
├── failed/
│
├── rejected/
│
├── duplicates/
│
└── spark_jobs/
    ├── main.py
    ├── spark_job.py
    ├── schema.py
    ├── utils.py
    ├── config.py
    └── file_processing_audit.py
```

**Folder responsibilities:**

- `transactions/` – Incoming transaction files.
- `archived/` – Successfully processed transaction files.
- `failed/` – Files associated with processing failures.
- `rejected/` – Files rejected during file-level validation.
- `duplicates/` – Files already processed successfully.
- `spark_jobs/` – PySpark application source files used by Dataproc Serverless.

---

## 12. Error Handling

The pipeline incorporates error handling at different stages of processing.

### 12.1 File-Level Error Handling

- Invalid filenames are identified before transaction processing.
- Invalid JSON files and invalid file structures are rejected.
- File-level validation failures are logged and moved to the rejected folder.
- File processing failures are recorded in the audit table.

### 12.2 Transaction-Level Error Handling

- Invalid transaction records are separated from valid records.
- Rejection reasons and validation details are maintained.
- Valid records continue through the Silver processing workflow.
- Rejected transaction records are loaded separately into BigQuery.

### 12.3 Processing and Infrastructure Failures

- Processing errors are logged with relevant error information.
- Audit status is updated to reflect processing failures.
- Files are moved to the failed folder only after the FAILED audit update succeeds.
- If the outcome of a transaction load is ambiguous, the pipeline attempts to reconcile the result before deciding on further processing.
- Files are archived only after successful completion and the SUCCESS audit update.
- Individual file failures do not prevent subsequent files from being processed.
- Unexpected batch-level exceptions are propagated to Dataproc and Airflow.

---

## 13. Security and Configuration

The project uses Google Cloud services and service accounts to manage access to the pipeline's resources.

### 13.1 Database Credential Management

Cloud SQL PostgreSQL credentials are retrieved from Google Secret Manager.

The project uses the Cloud SQL Python Connector with the `pg8000` driver to establish database connectivity.

The database connection is configured to use the Cloud SQL private IP.

### 13.2 Configuration Management

Environment-specific configuration values are maintained separately from the main processing logic in `config.py`.

These include:

- GCP project configuration.
- GCS bucket and folder configuration.
- BigQuery dataset and table identifiers.
- File naming convention.
- Audit status constants.
- Cloud SQL connection configuration.

### 13.3 Security Considerations

- Database passwords are retrieved from Secret Manager instead of being directly embedded in the application code.
- GCP service accounts are used for accessing Google Cloud resources.
- Appropriate IAM permissions should be assigned based on the responsibilities of each service account.
- Sensitive credentials and service account key files should not be committed to the GitHub repository.
- Public repositories should avoid exposing infrastructure-specific identifiers unnecessarily.

---

## Project Status

| Component | Status |
|---|---|
| GCS transaction file ingestion | Implemented |
| File-level validation | Implemented |
| Record-level schema validation | Implemented |
| Data quality checks | Implemented |
| Duplicate handling | Implemented |
| Transaction rejection handling | Implemented |
| Silver layer transformations | Implemented |
| BigQuery Silver loading | Implemented |
| Cloud SQL audit management | Implemented |
| Checkpoint-based recovery | Implemented |
| Airflow orchestration | Implemented |
| Gold layer | Planned |
| Enhanceds | Planned |

---

**Note:** The current project implementation focuses on reliable batch ingestion, validation, data quality, transaction enrichment, audit management and Silver layer processing. The Gold layer and the enhancements are planned for subsequent development.
