import os
import sys
import logging
import pandas as pd

from pymongo import MongoClient, UpdateOne
from pymongo.errors import ConnectionFailure


# ---------------------------------------------------------
# Logging configuration
# ---------------------------------------------------------
# Structured logging improves maintainability and helps
# troubleshooting in Dockerized environments.
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    handlers=[logging.StreamHandler(sys.stdout)]
)


# ---------------------------------------------------------
# Configuration
# ---------------------------------------------------------
# Environment variables allow flexible deployment across
# development, test and production environments (if needed).

MONGO_URI = os.getenv(
    "MONGO_URI",
    "mongodb://localhost:27017/"
)

DB_NAME = os.getenv(
    "MONGO_DB_NAME",
    "environmental_db"
)

COLLECTION_NAME = os.getenv(
    "MONGO_COLLECTION",
    "co2_emissions"
)

DATA_URL = os.getenv(
    "DATA_URL",
    "https://raw.githubusercontent.com/owid/co2-data/master/owid-co2-data.csv"
)

LOCAL_FILE = os.getenv(
    "LOCAL_FILE_PATH",
    "owid-co2-data.csv"
)

BATCH_SIZE = int(
    os.getenv("BATCH_SIZE", "1000")
)


def load_data(url: str, local_path: str) -> pd.DataFrame:
    """
    Load the OWID CO2 dataset.

    The pipeline first checks whether a local copy is available.
    If not, the dataset is downloaded directly from GitHub.
    """

    if os.path.exists(local_path):
        logging.info(f"Loading dataset from local file: {local_path}")
        df = pd.read_csv(local_path)
    else:
        logging.info(f"Loading dataset from remote source: {url}")
        df = pd.read_csv(url)

    logging.info(
        f"Dataset loaded successfully "
        f"({df.shape[0]} rows, {df.shape[1]} columns)."
    )

    return df


def preprocess_data(df: pd.DataFrame) -> list[dict]:
    """
    Prepare the dataset for MongoDB ingestion.

    - Replace NaN values with None for BSON compatibility
    - Ensure consistent data types
    - Convert DataFrame into a list of dictionaries
    """

    logging.info("Starting data cleansing and type conversion...")

    # Replace NaN with None to allow proper BSON serialization.
    df_clean = df.where(pd.notnull(df), None)

    # Ensure the year field is stored as integer.
    if "year" in df_clean.columns:
        df_clean["year"] = df_clean["year"].astype(int)

    records = df_clean.to_dict(orient="records")

    logging.info(
        f"Prepared {len(records)} records for ingestion."
    )

    return records


def ingest_to_mongodb(
    records: list[dict],
    uri: str,
    db_name: str,
    collection_name: str,
):
    """
    Execute idempotent batch ingestion into MongoDB.

    Reliability:
        Uses upserts and a unique compound index.

    Scalability:
        Uses bulk operations and configurable batch sizes.

    Maintainability:
        Reads configuration from environment variables and
        uses structured logging.
    """

    client = None

    try:
        logging.info(f"Connecting to MongoDB: {uri}")

        client = MongoClient(
            uri,
            serverSelectionTimeoutMS=5000
        )

        # Validate connectivity before processing.
        client.admin.command("ping")

        logging.info("Successfully connected to MongoDB.")

        db = client[db_name]
        collection = db[collection_name]

        # Create a compound unique index to guarantee
        # idempotent processing and prevent duplicates.
        logging.info(
            "Ensuring compound unique index "
            "on (country, year)..."
        )

        collection.create_index(
            [("country", 1), ("year", 1)],
            unique=True
        )

        logging.info("Preparing bulk upsert operations...")

        bulk_operations = [
            UpdateOne(
                {
                    "country": record["country"],
                    "year": record["year"]
                },
                {"$set": record},
                upsert=True
            )
            for record in records
            if record.get("country") and record.get("year")
        ]

        total_operations = len(bulk_operations)

        logging.info(
            f"Prepared {total_operations} upsert operations."
        )

        modified_count = 0
        upserted_count = 0

        # Execute writes in batches to reduce memory pressure
        # and network round-trips.
        for start in range(
            0,
            total_operations,
            BATCH_SIZE
        ):
            batch = bulk_operations[
                start:start + BATCH_SIZE
            ]

            # ordered=False allows MongoDB to process
            # operations more efficiently and avoids
            # stopping the entire batch because of a
            # single failed operation.
            result = collection.bulk_write(
                batch,
                ordered=False
            )

            modified_count += result.modified_count
            upserted_count += len(
                result.upserted_ids
            )

        logging.info(
            "Batch ingestion finished successfully."
        )

        logging.info(
            f"Inserted documents: {upserted_count}"
        )

        logging.info(
            f"Updated documents: {modified_count}"
        )

        # Faster estimation than count_documents({})
        document_count = (
            collection.estimated_document_count()
        )

        logging.info(
            f"Estimated document count in "
            f"{db_name}.{collection_name}: "
            f"{document_count}"
        )

    except ConnectionFailure as exc:
        logging.error(
            f"MongoDB connection failed: {exc}"
        )
        raise

    finally:
        if client:
            client.close()
            logging.info("MongoDB connection closed.")


def main():
    """
    Pipeline entry point.
    """

    try:
        df = load_data(
            DATA_URL,
            LOCAL_FILE
        )

        records = preprocess_data(df)

        ingest_to_mongodb(
            records,
            MONGO_URI,
            DB_NAME,
            COLLECTION_NAME
        )

    except Exception as exc:
        logging.critical(
            f"Pipeline failed: {exc}",
            exc_info=True
        )
        sys.exit(1)


if __name__ == "__main__":
    main()