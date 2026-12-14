from functools import lru_cache

from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    # MinIO / S3 Object Storage
    s3_endpoint: str
    s3_access_key: str
    s3_secret_key: str
    s3_bucket: str = "propmatch"
    aws_region: str = "us-east-1"

    # Redpanda / Kafka Event Buffer (v5.0)
    kafka_bootstrap_servers: str = "redpanda:9092"
    kafka_topic_raw: str = "listings.raw"
    kafka_topic_dlq: str = "listings.dlq"

    # Apache Iceberg REST Catalog (v5.0)
    iceberg_rest_uri: str = "http://iceberg-rest:8181"
    iceberg_warehouse: str = "s3://propmatch/warehouse"

    # Crawler Settings
    crawl_rate_limit_seconds: float = 2.0
    crawl_max_retries: int = 3
    crawl_user_agents_file: str = "config/user_agents.txt"

    # Entity Resolution (Theo Proposal v4.1)
    er_match_threshold: float = 0.82
    er_min_weight_sum: float = 0.50
    er_max_cluster_size: int = 10
    er_subblock_limit: int = 1000

    model_config = SettingsConfigDict(env_file=".env", extra="ignore")


@lru_cache
def get_settings() -> Settings:
    return Settings()
