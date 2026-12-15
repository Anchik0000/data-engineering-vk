from pathlib import Path

from pyiceberg.catalog.sql import SqlCatalog

HW7_DIR = Path(__file__).resolve().parent.parent
PROJECT_DIR = HW7_DIR.parent
HW6_DIR = PROJECT_DIR / "hw6"

CATALOG_DB = HW6_DIR / "catalog" / "iceberg_catalog.db"
DATA_DIR = HW7_DIR / "data"
LOGS_DIR = HW7_DIR / "logs"
OUTPUT_DIR = HW7_DIR / "output"
SCHEMAS_DIR = HW7_DIR / "schemas"

BATCH_FILE = DATA_DIR / "vacancies_batch.jsonl"
ANSWERS_EXPORT_CSV = OUTPUT_DIR / "vacancy_answers_1c.csv"

KAFKA_BOOTSTRAP_SERVERS = "localhost:9092"
TOPIC_VACANCIES = "vacancies"
TOPIC_ANSWERS = "answers"
NUM_PARTITIONS = 2

GROUP_DECISION_SERVICE = "decision-service-group"
GROUP_ICEBERG_SINK = "iceberg-sink-group"

S3_ENDPOINT = "http://localhost:9000"
S3_ACCESS_KEY = "hhadmin"
S3_SECRET_KEY = "hhadmin-secret"
S3_REGION = "us-east-1"
S3_BUCKET = "hh-lake-hw6"
WAREHOUSE_S3 = f"s3://{S3_BUCKET}/warehouse"

ICEBERG_NAMESPACE = "hh"
BRONZE_TABLE_ID = "hh.bronze_vacancies"
SILVER_TABLE_ID = "hh.silver_vacancies_1c"
ANSWERS_TABLE_ID = "hh.streaming_answers_1c"

MODEL_NAME = "regex-morph-v1"
INFERENCE_PAUSE_SECONDS = 1.5

SINK_BATCH_SIZE = 15
SINK_FLUSH_INTERVAL_SECONDS = 5.0


def get_iceberg_catalog() -> SqlCatalog:
    if not CATALOG_DB.exists():
        raise FileNotFoundError(f"Не найден каталог ДЗ №6: {CATALOG_DB}")
    return SqlCatalog(
        "hh_catalog",
        **{
            "uri": f"sqlite:///{CATALOG_DB.as_posix()}",
            "warehouse": WAREHOUSE_S3,
            "py-io-impl": "pyiceberg.io.fsspec.FsspecFileIO",
            "s3.endpoint": S3_ENDPOINT,
            "s3.access-key-id": S3_ACCESS_KEY,
            "s3.secret-access-key": S3_SECRET_KEY,
            "s3.region": S3_REGION,
            "s3.path-style-access": "true",
        },
    )
