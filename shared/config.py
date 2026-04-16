import os
from dotenv import load_dotenv

load_dotenv()


class Config:
    APP_ENV = os.getenv("APP_ENV", "local")

    KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
    KAFKA_RAW_TOPIC = os.getenv("KAFKA_RAW_TOPIC", "raw-logs")
    KAFKA_DLQ_TOPIC = os.getenv("KAFKA_DLQ_TOPIC", "dead-letter-logs")
    KAFKA_ALERT_TOPIC = os.getenv("KAFKA_ALERT_TOPIC", "anomaly-alerts")
    ARCHIVE_TOPIC = os.getenv("ARCHIVE_TOPIC", "raw-log-archive")

    POSTGRES_HOST = os.getenv("POSTGRES_HOST", "localhost")
    POSTGRES_PORT = int(os.getenv("POSTGRES_PORT", "5432"))
    POSTGRES_DB = os.getenv("POSTGRES_DB", "logpipeline")
    POSTGRES_USER = os.getenv("POSTGRES_USER", "postgres")
    POSTGRES_PASSWORD = os.getenv("POSTGRES_PASSWORD", "postgres")

    AWS_REGION = os.getenv("AWS_REGION", "ap-south-1")
    S3_BUCKET = os.getenv("S3_BUCKET", "distributed-log-pipeline-local")

    MINIO_ENDPOINT = os.getenv("MINIO_ENDPOINT", "http://minio:9000")
    MINIO_ACCESS_KEY = os.getenv("MINIO_ACCESS_KEY", "minioadmin")
    MINIO_SECRET_KEY = os.getenv("MINIO_SECRET_KEY", "minioadmin")
    MINIO_BUCKET = os.getenv("MINIO_BUCKET", "raw-log-archives")

    PRODUCER_EVENT_RATE_PER_SEC = int(os.getenv("PRODUCER_EVENT_RATE_PER_SEC", "2"))
    PRODUCER_DUPLICATE_PROBABILITY = float(os.getenv("PRODUCER_DUPLICATE_PROBABILITY", "0.10"))
    PRODUCER_MALFORMED_PROBABILITY = float(os.getenv("PRODUCER_MALFORMED_PROBABILITY", "0.05"))
    PRODUCER_BURST_PROBABILITY = float(os.getenv("PRODUCER_BURST_PROBABILITY", "0.10"))
    PRODUCER_BURST_SIZE = int(os.getenv("PRODUCER_BURST_SIZE", "5"))

    ALERT_WINDOW_SECONDS = int(os.getenv("ALERT_WINDOW_SECONDS", "60"))
    ALERT_THRESHOLD_COUNT = int(os.getenv("ALERT_THRESHOLD_COUNT", "3"))
    ALERT_COOLDOWN_SECONDS = int(os.getenv("ALERT_COOLDOWN_SECONDS", "120"))

    ARCHIVE_BATCH_SIZE = int(os.getenv("ARCHIVE_BATCH_SIZE", "10"))
    ARCHIVE_FLUSH_INTERVAL_SECONDS = int(os.getenv("ARCHIVE_FLUSH_INTERVAL_SECONDS", "15"))
    ARCHIVE_MAX_RETRIES = int(os.getenv("ARCHIVE_MAX_RETRIES", "5"))
    ARCHIVE_RETRY_BASE_DELAY_SECONDS = int(os.getenv("ARCHIVE_RETRY_BASE_DELAY_SECONDS", "2"))
    ARCHIVE_RETRY_MAX_DELAY_SECONDS = int(os.getenv("ARCHIVE_RETRY_MAX_DELAY_SECONDS", "30"))

    API_HOST = os.getenv("API_HOST", "0.0.0.0")
    API_PORT = int(os.getenv("API_PORT", "5000"))

    @classmethod
    def database_url(cls) -> str:
        return (
            f"postgresql://{cls.POSTGRES_USER}:{cls.POSTGRES_PASSWORD}"
            f"@{cls.POSTGRES_HOST}:{cls.POSTGRES_PORT}/{cls.POSTGRES_DB}"
        )