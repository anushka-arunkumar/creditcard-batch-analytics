import json
import argparse
import logging
from config import (
    BQ_TRANSACTIONS_TABLE_ID,
    TRANSACTIONS_LOADED_STATUS,
    TRANSACTION_REJECTIONS_LOADED_STATUS,
    STARTED_STATUS,
    SUCCESS_STATUS,
    FAILED_STATUS,
)
from spark_job import (
    create_sparksession,
    read_transactions_from_gcs,
    read_cardholders_from_bq,
    process_transactions,
    load_bq_table,
    get_recovery_rejected_transactions,
    read_bq_transaction_ids,
    load_rejections_idempotently,
)
from utils import (
    is_valid_transaction_filename,
    reject_transaction_file,
    move_failed_transaction_file,
    archive_transaction_file,
    get_file_id,
    check_file_id_exists_in_bq,
    move_duplicate_file,
    record_validation_failure,
)
from file_processing_audit import (
    insert_file_audit,
    update_file_audit_success,
    update_file_audit_failed,
    update_status_by_audit_id,
    get_audit_id_and_processing_status,
)
from schema import is_schema_valid

logging.basicConfig(
    level=logging.INFO, format="%(asctime)s - %(name)s - %(levelname)s - %(message)s"
)
logger = logging.getLogger(__name__)


def parse_arguments():

    parser = argparse.ArgumentParser()
    parser.add_argument("--source-files", required=True)
    args = parser.parse_args()

    source_files_json = args.source_files.strip()

    if source_files_json.startswith("(") and source_files_json.endswith(")"):
        source_files_json = source_files_json[1:-1].strip()

    try:
        source_files = json.loads(source_files_json)
    except json.JSONDecodeError as e:
        raise ValueError(f"invalid json received for --source-files: {e}")

    if not isinstance(source_files, list):
        raise ValueError("--source-files must contain a json list")

    if not all(
        isinstance(file_path, str) and file_path.strip() for file_path in source_files
    ):
        raise ValueError("--source_files contains an invalid file uri")

    return source_files


def process_single_file(
    spark, cardholders_df, json_file_path, audit_id=None, resume_from=None
):
    audit_started = False

    # it restores the previous execution's state
    transactions_loaded = resume_from in (
        TRANSACTIONS_LOADED_STATUS,
        TRANSACTION_REJECTIONS_LOADED_STATUS,
    )

    transaction_rejections_loaded = resume_from == TRANSACTION_REJECTIONS_LOADED_STATUS
    transaction_load_attempted = False
    transaction_load_state_unknown = False
    audit_success = False
    records_read = None
    records_processed = None
    records_rejected = None

    file_name = json_file_path.rsplit("/", 1)[-1]
    file_id = get_file_id(json_file_path)

    try:
        logger.info(
            "Processing file: %s | file_id: %s | resume_from: %s",
            file_name,
            file_id,
            resume_from,
        )

        # Step 1: Create STARTED audit record if this is a new attempt
        if audit_id is None:
            audit_id = insert_file_audit(file_id, file_name)
        audit_started = True

        # Recovery case: rejection records were already loaded
        # Only the final SUCCESS audit update remains
        if resume_from == TRANSACTION_REJECTIONS_LOADED_STATUS:
            update_file_audit_success(audit_id, file_id)
            audit_success = True

        else:
            # Step 2: Read source transactions
            transactions_df = read_transactions_from_gcs(spark, json_file_path)

            # Step 3: Count source records
            records_read = transactions_df.count()

            # Step 4: Validate file_id inside transaction records
            file_ids = [
                row["file_id"]
                for row in transactions_df.select("file_id")
                .distinct()
                .limit(2)
                .collect()
            ]

            if len(file_ids) != 1 or file_ids[0] != file_id:
                raise ValueError(
                    f"File ID mismatch in {file_name}. "
                    f"Expected: {file_id}, found: {file_ids}"
                )

            # -------------------------------------------------
            # Recovery path: STARTED or TRANSACTIONS_LOADED
            # -------------------------------------------------
            recovery_required = resume_from == TRANSACTIONS_LOADED_STATUS

            if resume_from == STARTED_STATUS:
                # STARTED can mean:
                # 1. Transaction load never completed
                # 2. Transaction load completed, but audit update failed

                try:
                    transaction_exists = check_file_id_exists_in_bq(
                        file_id, BQ_TRANSACTIONS_TABLE_ID
                    )
                except Exception:
                    transaction_load_state_unknown = True
                    raise

                if transaction_exists:
                    logger.info(
                        "Transactions already exist in BigQuery for "
                        "file_id: %s. Resuming recovery.",
                        file_id,
                    )

                    transactions_loaded = True
                    recovery_required = True

                    # Reconcile the audit checkpoint
                    update_status_by_audit_id(audit_id, TRANSACTIONS_LOADED_STATUS)

                else:
                    logger.info(
                        "No transactions found in BigQuery for file_id: %s. "
                        "Restarting processing from Step 2.",
                        file_id,
                    )

            if recovery_required:
                rejected_df = get_recovery_rejected_transactions(
                    spark, transactions_df, file_id
                )
                existing_transaction_ids = read_bq_transaction_ids(spark, file_id)
                records_processed = existing_transaction_ids.count()
                records_rejected = rejected_df.count()

                logger.info(
                    "Recovery counts | file_id=%s | read=%d | "
                    "already_loaded=%d | recovery_rejections=%d",
                    file_id,
                    records_read,
                    records_processed,
                    records_rejected,
                )

                # Load only rejection records whose transaction_id
                # does not already exist in the rejection table
                load_rejections_idempotently(spark, rejected_df)

                transaction_rejections_loaded = True

            else:
                # -------------------------------------------------
                # Normal processing path: NEW / RETRY / STARTED
                # with no transactions in BigQuery
                # -------------------------------------------------

                # Step 5: Apply data-quality rules and transformations
                enriched_df, rejected_df = process_transactions(
                    spark, cardholders_df, transactions_df
                )

                # Step 6: Count processed and rejected records
                records_processed = enriched_df.count()
                records_rejected = rejected_df.count()

                logger.info(
                    "File counts | file_id=%s | read=%d | "
                    "processed=%d | rejected=%d",
                    file_id,
                    records_read,
                    records_processed,
                    records_rejected,
                )

                # Step 7: Load valid transactions into BigQuery
                transaction_load_attempted = True
                load_bq_table(enriched_df, BQ_TRANSACTIONS_TABLE_ID)
                transactions_loaded = True

                # Step 8: Update audit checkpoint
                update_status_by_audit_id(audit_id, TRANSACTIONS_LOADED_STATUS)

                # Step 9: Load rejected transactions idempotently
                load_rejections_idempotently(spark, rejected_df)

                transaction_rejections_loaded = True

            # Step 10: Update rejection-load checkpoint
            update_status_by_audit_id(audit_id, TRANSACTION_REJECTIONS_LOADED_STATUS)

            # Step 11: Mark audit SUCCESS
            update_file_audit_success(
                audit_id,
                file_id,
                records_read,
                records_processed,
                records_rejected,
            )

            audit_success = True

    except Exception as e:

        logger.exception("Processing failed for file: %s", file_name)

        # Do not move the file if STARTED audit insertion failed
        if not audit_started:
            logger.error(
                "STARTED audit insertion failed. Leaving source file untouched: %s",
                file_name,
            )
            return

        # Reconcile an ambiguous BigQuery transaction-load outcome
        # For example, BigQuery may have committed the write even though
        # the client received an exception before confirming completion
        if transaction_load_attempted and not transactions_loaded:
            try:
                transactions_loaded = check_file_id_exists_in_bq(
                    file_id, BQ_TRANSACTIONS_TABLE_ID
                )
            except Exception:
                transaction_load_state_unknown = True
                logger.exception(
                    "Could not determine whether transaction loading "
                    "completed for file_id: %s. Leaving source file "
                    "untouched for recovery",
                    file_id,
                )

        # If transaction loading completed, preserve the checkpoint
        # and source file for the next recovery attempt
        if transactions_loaded:
            logger.warning(
                "Transactions are already loaded for file_id: %s. "
                "Preserving audit checkpoint and source file for recovery.",
                file_id,
            )
            return

        # If the transaction-load outcome is unknown, do not mark FAILED
        # or move the file. A later recovery attempt can reconcile it.
        if transaction_load_state_unknown:
            return

        # Transaction loading did not complete
        # Mark this attempt FAILED and move the source file
        try:
            update_file_audit_failed(
                audit_id,
                file_id,
                str(e),
                records_read,
                records_processed,
                records_rejected,
            )
        except Exception:
            logger.exception("Could not update FAILED audit for file_id: %s", file_id)

        try:
            move_failed_transaction_file(json_file_path)
        except Exception:
            logger.exception("Could not move file to failed folder: %s", file_name)

        return

    # Step 12: Archive only after the SUCCESS audit update
    if audit_success:
        try:
            archive_transaction_file(json_file_path)

        except Exception:
            logger.exception(
                "Processing succeeded, but archiving failed for file: %s", file_name
            )


def main(transaction_files):

    spark = None

    try:

        logger.info("starting credit card batch processing")

        # Step 1: Validate filenames & check processing_status
        valid_files = []

        for json_file_path in transaction_files:

            if is_valid_transaction_filename(json_file_path):

                file_name = json_file_path.rsplit("/", 1)[-1]
                file_id = get_file_id(json_file_path)
                audit_id, processing_status = get_audit_id_and_processing_status(
                    file_id
                )

                if processing_status == SUCCESS_STATUS:
                    logger.warning(
                        "duplicate file has SUCCESS audit status: %s", json_file_path
                    )

                    try:
                        move_duplicate_file(json_file_path)
                    except Exception:
                        logger.exception(
                            "could not move duplicate file: %s", json_file_path
                        )
                    continue

                # FAILED means a new processing attempt
                if processing_status == FAILED_STATUS:
                    audit_id = None
                    processing_status = None

                valid_schema, error_msg = is_schema_valid(json_file_path)

                if valid_schema:
                    valid_files.append((json_file_path, audit_id, processing_status))
                else:
                    logger.warning(
                        "Schema validation failed for file: %s | Reason: %s",
                        json_file_path,
                        error_msg,
                    )
                    error_message = f"Schema Validation Error: {error_msg}"
                    record_validation_failure(
                        json_file_path, audit_id, file_name, file_id, error_message
                    )

                    # logger.warning(
                    #     "Schema validation failed for file: %s | Reason: %s",
                    #     json_file_path,
                    #     error_msg,
                    # )

                    # try:
                    #     if audit_id is None:
                    #         audit_id = insert_file_audit(file_id, file_name)
                    #     update_file_audit_failed(
                    #         audit_id,
                    #         file_id,
                    #         f"Schema Validation Error: {error_msg}",
                    #         records_read=0,
                    #         records_processed=0,
                    #         records_rejected=0,
                    #     )
                    # except Exception:
                    #     logger.exception(
                    #         "could not log schema failure to audit table for file_id: %s",
                    #         file_id,
                    #     )

                    # try:
                    #     reject_transaction_file(json_file_path)
                    # except Exception:
                    #     logger.exception(
                    #         "could not move schema invalid file to rejected folder: %s",
                    #         json_file_path,
                    #     )

            else:
                invalid_file_name = json_file_path.rsplit("/", 1)[-1]
                logger.warning("invalid transaction file name: %s", invalid_file_name)
                invalid_file_id = "unable to extract file_id due to invalid file name"
                error_msg = f"Invalid transaction file name: {invalid_file_name}. Filename violates regex ^transactions_[a-f0-9]{16}_\d{8}\.json$"
                record_validation_failure(
                    json_file_path, None, invalid_file_name, invalid_file_id, error_msg
                )
                # invalid_file_name = json_file_path.rsplit("/", 1)[-1]

                # try:
                #     if audit_id is None:
                #         audit_id = insert_file_audit(None, invalid_file_name)
                #     update_file_audit_failed(
                #         audit_id,
                #         None,
                #         records_read=None,
                #         records_processed=None,
                #         records_rejected=None,
                #     )
                # except Exception:
                #     logger.exception(
                #         "could not log invalid file name failure to audit table for file name: %s",
                #         invalid_file_name,
                #     )

                # try:
                #     reject_transaction_file(json_file_path)
                # except Exception:
                #     logger.exception(
                #         "Could not move invalid file to rejected folder: %s",
                #         json_file_path,
                #     )

        if not valid_files:
            logger.info("no valid transaction files available for processing")
            return

        # Step 2: Create one SparkSession
        spark = create_sparksession()

        # Step 3: Read cardholders from BigQuery once
        cardholders_df = read_cardholders_from_bq(spark)

        # Step 4: Process valid files one at a time
        for json_file_path, audit_id, processing_status in valid_files:

            process_single_file(
                spark, cardholders_df, json_file_path, audit_id, processing_status
            )

        logger.info("Batch processing completed")

    except Exception:

        logger.exception("Batch processing job failed")

        # Make the Dataproc job fail instead of appearing successful
        raise

    finally:

        if spark:
            logger.info("Stopping SparkSession")
            spark.stop()


if __name__ == "__main__":

    transaction_files = parse_arguments()
    main(transaction_files)
