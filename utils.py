import re
import logging
from google.cloud import storage, bigquery
from datetime import datetime
from config import (
    GCP_PROJECT_ID,
    GCS_BUCKET,
    GCS_ARCHIVED_FOLDER,
    GCS_FAILED_FOLDER,
    GCS_REJECTED_FOLDER,
    GCS_DUPLICATES_FOLDER,
    TRANSACTION_FILE_REGEX,
)
from file_processing_audit import (
    insert_file_audit,
    update_file_audit_failed
)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger(__name__)


def get_file_id(json_file_path):

    filename = json_file_path.rsplit("/", 1)[-1]
    match = re.match(TRANSACTION_FILE_REGEX, filename)
    return match.group(1)


def is_valid_transaction_filename(json_file_path):

    filename = json_file_path.rsplit("/", 1)[-1]

    match = re.fullmatch(TRANSACTION_FILE_REGEX, filename)

    if not match:
        return False

    try:
        datetime.strptime(match.group(2), "%Y%m%d")
    except ValueError:
        return False

    return True


def move_gcs_file(gcs_file_path, destination_folder):

    excepted_prefix = f"gs://{GCS_BUCKET}/"

    if not gcs_file_path.startswith(excepted_prefix):
        raise ValueError(f"Expected a GCS path in bucket {GCS_BUCKET}: {gcs_file_path}")

    source_blob_name = gcs_file_path[len(excepted_prefix) :]

    filename = source_blob_name.rsplit("/", 1)[-1]

    destination_blob_name = f"{destination_folder}{filename}"

    storage_client = storage.Client()
    bucket = storage_client.bucket(GCS_BUCKET)

    source_blob = bucket.blob(source_blob_name)
    destination_blob = bucket.blob(destination_blob_name)

    if not source_blob.exists():
        raise FileNotFoundError(f"Source GCS object does not exist: {gcs_file_path}")

    if destination_blob.exists():
        raise FileExistsError(
            f"Destination already exists; refusing to overwrite: "
            f"gs://{GCS_BUCKET}/{destination_blob_name}"
        )

    bucket.copy_blob(source_blob, bucket, destination_blob_name)

    source_blob.delete()

    destination_path = f"gs://{GCS_BUCKET}/{destination_blob_name}"

    logger.info("Moved GCS object from %s to %s", gcs_file_path, destination_path)

    return destination_path


def archive_transaction_file(gcs_file_path):
    return move_gcs_file(gcs_file_path, GCS_ARCHIVED_FOLDER)


def move_failed_transaction_file(gcs_file_path):
    return move_gcs_file(gcs_file_path, GCS_FAILED_FOLDER)


def reject_transaction_file(gcs_file_path):
    return move_gcs_file(gcs_file_path, GCS_REJECTED_FOLDER)


def move_duplicate_file(gcs_file_path):
    return move_gcs_file(gcs_file_path, GCS_DUPLICATES_FOLDER)


def check_file_id_exists_in_bq(file_id, bq_table_id):

    bq_client = bigquery.Client(project=GCP_PROJECT_ID)

    query = f"""
        SELECT 1
        FROM `{bq_table_id}`
        WHERE file_id = @file_id
        LIMIT 1
    """

    job_config = bigquery.QueryJobConfig(
        query_parameters=[bigquery.ScalarQueryParameter("file_id", "STRING", file_id)]
    )

    results = bq_client.query(query, job_config=job_config).result()

    return any(results)


def record_validation_failure(json_file_path, audit_id, file_name, file_id, error_message):

    try:
        if audit_id is None:
            audit_id = insert_file_audit(file_id, file_name)      

        update_file_audit_failed(
            audit_id,
            file_id,
            error_message,
            records_read=None,
            records_processed=None,
            records_rejected=None,
        )    
    except Exception:
        logger.exception(
            "could not log validation failure to audit table for file name: %s", file_name
        )
        return

    try:
        reject_transaction_file(json_file_path)
    except Exception:
        logger.exception(
            "Could not move invalid file to rejected folder: %s",
            json_file_path,
        )