import pytest
import spark_job
from pyspark.sql import SparkSession
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    DoubleType,
    BooleanType,
    IntegerType
)

@pytest.fixture(scope="module")
def spark():
    spark = (
        SparkSession.builder
        .appName("PySparkUnitTest")
        .master("local[2]")
        .getOrCreate()
    )
    yield spark 
    spark.stop()

class TestBuildSilverTransactions:

    @pytest.fixture(autouse=True)
    def setup_data(self, spark):    # spark is automatically injected by pytest from the Spark fixture we created earlier
        self.file_id = "44089c7d8f2753ce"

        txn_schema = StructType([
            StructField("transaction_id", StringType(), True),
            StructField("cardholder_id", StringType(), True),
            StructField("merchant_id", StringType(), True),
            StructField("merchant_name", StringType(), True),
            StructField("merchant_category", StringType(), True),
            StructField("transaction_amount", DoubleType(), True),
            StructField("transaction_currency", StringType(), True),
            StructField("transaction_timestamp", StringType(), True),
            StructField("transaction_status", StringType(), True),
            StructField("fraud_flag", BooleanType(), True),
            StructField("device_type", StringType(), True),
            StructField("merchant_location", StringType(), True),
            StructField("file_id", StringType(), True),
        ])

        txn_data = [
            (
                f"{self.file_id}-TXN-0001",
                "CH001", "M001", "Walmart", "Groceries",
                120.50, "USD", "2025-02-04T10:00:00",
                "SUCCESS", False, "Mobile", "NY,USA",
                self.file_id
            ),
            (
                f"{self.file_id}-TXN-0002",
                "CH002", "M002", "Expedia", "Travel",
                9500.75, "CAD", "2025-02-04T12:30:00",
                "PENDING", True, "Web", "TO,CA",
                self.file_id
            ),
            (
                f"{self.file_id}-TXN-0003",
                "CH003", "M003", "Amazon", "Shopping",
                75.20, "GBP", "2025-02-04T15:45:00",
                "FAILED", False, "Mobile", "SF,USA",
                self.file_id
            ),
        ]

        self.txn_df = spark.createDataFrame(txn_data, txn_schema)

        cards_schema = StructType([
            StructField("cardholder_id", StringType(), True),
            StructField("customer_name", StringType(), True),
            StructField("reward_points", IntegerType(), True),
            StructField("risk_score", DoubleType(), True),
            StructField("preferred_currency", StringType(), True)
        ])

        cards_data = [
            ("CH001", "John Doe", 4500, 0.15, "USD"),
            ("CH002", "Jane Smith", 1200, 0.35, "CAD"),
            ("CH003", "Ali Khan", 8000, 0.10, "GBP"),
        ]

        self.cards_df = spark.createDataFrame(cards_data, cards_schema)

    def get_silver_df(self, monkeypatch):

        monkeypatch.setattr(
            spark_job,
            "apply_data_quality_rules",
            lambda spark, transactions_df, cardholders_df:
                (transactions_df, transactions_df.limit(0))
        )

        silver_df, rejected_df = spark_job.build_silver_transactions(
            spark,
            self.cards_df,
            self.txn_df
        )

        return silver_df, rejected_df

    def test_transaction_categories(self, monkeypatch):

        silver_df, _ = self.get_silver_df(monkeypatch)

        mapping = {
            row["transaction_id"]: row["transaction_category"]
            for row in silver_df.select(
                "transaction_id", "transaction_category"
            ).collect()
        }

        assert mapping[f"{self.file_id}-TXN-0001"] == "Medium"
        assert mapping[f"{self.file_id}-TXN-0002"] == "High"
        assert mapping[f"{self.file_id}-TXN-0003"] == "Low"

    def test_transaction_timestamp_is_standardized(self, monkeypatch):

        silver_df, _ = self.get_silver_df(monkeypatch)

        timestamp_field = next(
            field for field in silver_df.schema.fields
            if field.name == "transaction_timestamp"
        )

        assert timestamp_field.dataType.typeName() == "timestamp"
        
    def test_merchant_information(self, monkeypatch):

        silver_df, _ = self.get_silver_df(monkeypatch)

        rows = {
            row["transaction_id"]: row["merchant_info"]
            for row in silver_df.collect() 
        }

        assert rows[f"{self.file_id}-TXN-0001"] == "Walmart - NY,USA"
        assert rows[f"{self.file_id}-TXN-0002"] == "Expedia - TO,CA"

    def test_cardholder_enrichment(self, monkeypatch):
    
            silver_df, _ = self.get_silver_df(monkeypatch)
    
            rows = {
                row["transaction_id"]: row.asDict()
                for row in silver_df.collect()
            }
    
            row = rows[f"{self.file_id}-TXN-0001"]
    
            assert row["customer_name"] == "John Doe"
            assert row["preferred_currency"] == "USD"
            assert row["risk_score"] == 0.15
          
    def test_updated_reward_points(self, monkeypatch):

        silver_df, _ = self.get_silver_df(monkeypatch)

        # rows = {
        #     row["transaction_id"]: row.asDict()
        #     for row in silver_df.collect()
        # }

        rows = {
            row["transaction_id"]: row["updated_reward_points"]
            for row in silver_df.collect()
        }

        assert rows[f"{self.file_id}-TXN-0001"] == 4512
        assert rows[f"{self.file_id}-TXN-0002"] == 2150
        assert rows[f"{self.file_id}-TXN-0003"] == 8008

    def test_processed_row_count(self, monkeypatch):

        silver_df, _ = self.get_silver_df(monkeypatch)

        assert silver_df.count() == 3

# class contains tests related to your validate_record_schema() function
class TestRecordSchemaValidation:

    def test_invalid_transaction_id_is_rejected(self, spark):

        file_id = "44089c7d8f2753ce"

        schema = StructType([
            StructField("transaction_id", StringType(), True),
            StructField("cardholder_id", StringType(), True),
            StructField("merchant_id", StringType(), True),
            StructField("merchant_name", StringType(), True),
            StructField("merchant_category", StringType(), True),
            StructField("transaction_amount", DoubleType(), True),
            StructField("transaction_currency", StringType(), True),
            StructField("transaction_timestamp", StringType(), True),
            StructField("transaction_status", StringType(), True),
            StructField("fraud_flag", BooleanType(), True),
            StructField("device_type", StringType(), True),
            StructField("merchant_location", StringType(), True),
            StructField("file_id", StringType(), True),
        ])

        data = [
            (
                "INVALID-ID",
                "CH001", "M001", "Walmart", "Groceries",
                120.50, "USD", "2025-02-04T10:00:00",
                "SUCCESS", False, "Mobile", "NY,USA",
                file_id
            )
        ]  

        df = spark.createDataFrame(data, schema) 

        valid_df, invalid_df = spark_job.validate_record_schema(df) 

        assert valid_df.count() == 0
        assert invalid_df.count() == 1

        rejection = invalid_df.first()

        assert rejection["rejection_reason"] == "SCHEMA_VALIDATION_FAILED"
        assert "INVALID_TRANSACTION_ID" in rejection["rejection_details"]
