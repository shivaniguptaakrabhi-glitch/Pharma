"""Dagster ConfigurableResource definitions for Cloudflare R2 and PostgreSQL using EnvVar secrets."""

import os

import boto3
import psycopg
from botocore.config import Config
from dagster import ConfigurableResource, EnvVar


class R2Resource(ConfigurableResource):
    """Cloudflare R2 (S3-compatible) resource used by Silver and Gold."""

    account_id: str = EnvVar("R2_ACCOUNT_ID")
    access_key_id: str = EnvVar("R2_ACCESS_KEY_ID")
    secret_access_key: str = EnvVar("R2_SECRET_ACCESS_KEY")
    bucket_name: str = EnvVar("R2_BUCKET_NAME")
    endpoint_url: str = os.getenv("R2_ENDPOINT_URL") or os.getenv("S3_ENDPOINT_URL") or ""
    session_token: str = os.getenv("R2_SESSION_TOKEN") or os.getenv("AWS_SESSION_TOKEN") or ""
    region: str = os.getenv("R2_REGION") or os.getenv("AWS_DEFAULT_REGION") or "auto"
    prefix: str = os.getenv("R2_PREFIX") or os.getenv("S3_PREFIX") or "tata-1mg"
    public_base_url: str = os.getenv("R2_PUBLIC_BASE_URL", "")

    def resolved_endpoint_url(self) -> str | None:
        if self.endpoint_url:
            return self.endpoint_url.rstrip("/")
        if self.account_id:
            return f"https://{self.account_id.strip()}.r2.cloudflarestorage.com"
        return None

    def partition_json_key(self, partition_id: str) -> str:
        return f"{self.prefix.rstrip('/')}/partitions/{partition_id}.json"

    def legacy_shard_json_key(self, partition_id: str) -> str:
        return f"{self.prefix.rstrip('/')}/shards/{partition_id}.json"

    def shard_json_key(self, shard_id: str) -> str:
        return self.partition_json_key(shard_id)

    def image_prefix(self) -> str:
        return f"{self.prefix.rstrip('/')}/images"

    def get_client(self):
        """Return an authenticated boto3 S3-compatible client for Cloudflare R2."""
        return boto3.client(
            "s3",
            endpoint_url=self.resolved_endpoint_url(),
            region_name=self.region or "auto",
            aws_access_key_id=self.access_key_id,
            aws_secret_access_key=self.secret_access_key,
            aws_session_token=self.session_token or None,
            config=Config(
                signature_version="s3v4",
                max_pool_connections=64,
                retries={"max_attempts": 5, "mode": "standard"},
            ),
        )


class PostgresResource(ConfigurableResource):
    """PostgreSQL resource used by Silver (dlt) and Gold (API-serving tables)."""

    dsn: str = EnvVar("DATABASE_URL")
    silver_schema: str = "pharma"
    gold_schema: str = "gold"
    api_role_name: str = "pharma_api_ro"
    api_role_password: str = os.getenv("API_DB_PASSWORD", "")
    ensure_api_role: bool = True

    def connect(self) -> psycopg.Connection:
        return psycopg.connect(self.dsn)
