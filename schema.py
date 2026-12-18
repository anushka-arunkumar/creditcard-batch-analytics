import json
import logging
from google.cloud import storage
from jsonschema import validate, ValidationError

logger = logging.getLogger(__name__)
logger.setLevel(logging.INFO)


def is_schema_valid(json_file_path):
    """
    Perform file-level validation.

    Validations:
        1. GCS path format
        2. File exists
        3. File is not empty
        4. File is readable
        5. Valid JSON syntax
        6. Top-level structure is a non-empty array

    Individual transaction schema validation is handled
    separately in spark_job.py.
    """

    try:
        if not json_file_path.startswith("gs://"):
            error_msg = f"Invalid GCS path format: {json_file_path}"
            logger.error(error_msg)
            return False, error_msg

        parts = json_file_path[5:].split("/", 1)

        if len(parts) != 2 or not parts[0] or not parts[1]:
            error_msg = f"Invalid GCS path format: {json_file_path}"
            logger.error(error_msg)
            return False, error_msg

        bucket_name = parts[0]
        blob_name = parts[1]

        gcs_client = storage.Client()
        bucket = gcs_client.bucket(bucket_name)
        blob = bucket.blob(blob_name)

        if not blob.exists():
            error_msg = f"File does not exist in GCS: {json_file_path}"
            logger.warning(error_msg)
            return False, error_msg

        if blob.size == 0:
            error_msg = f"File is empty: {json_file_path}"
            logger.warning(error_msg)
            return False, error_msg

        file_content = blob.download_as_text()

        data = json.loads(file_content)

        # Validate top-level structure
        if not isinstance(data, list):
            error_msg = (
                f"Invalid top-level JSON structure in {json_file_path}. "
                "Expected a JSON array."
            )
            logger.warning(error_msg)
            return False, error_msg

        # Validate non-empty array
        if not data:
            error_msg = f"JSON array contains no transactions: {json_file_path}"
            logger.warning(error_msg)
            return False, error_msg

        logger.info("File-level validation successful: %s", json_file_path)

        return True, None

    except json.JSONDecodeError as e:
        error_msg = f"Invalid JSON syntax in file {json_file_path}: {str(e)}"
        logger.warning(error_msg)
        return False, error_msg

    except Exception as e:
        error_msg = (
            f"Unexpected error while validating file " f"{json_file_path}: {str(e)}"
        )
        logger.exception(error_msg)
        return False, error_msg
