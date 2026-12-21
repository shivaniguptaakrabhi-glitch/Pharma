"""Dagster resources for Cloudflare R2 and PostgreSQL.

Required secrets use EnvVar (resolved when a run launches, never at import time, never stored in the Dagster
instance). Optional settings fall back to environment variables lazily, at call time - so `dagster dev` picking up
a `.env`, Docker `env_file`, and explicit constructor arguments (tests) all behave the same way.
"""

import os

import boto3
from botocore.config import Config
from dagster import ConfigurableResource, EnvVar

DEFAULT_PREFIX = "tata-1mg"


def _pick(explicit: str, *env_names: str) -> str:
    if explicit:
        return explicit
    for name in env_names:
        value = os.getenv(name)
        if value:
            return value
    return ""


class R2Resource(ConfigurableResource):
    """Cloudflare R2 (S3-compatible) bucket holding Bronze shards and images."""

    bucket_name: str = EnvVar("R2_BUCKET_NAME")
    access_key_id: str = EnvVar("R2_ACCESS_KEY_ID")
    secret_access_key: str = EnvVar("R2_SECRET_ACCESS_KEY")
    account_id: str = ""  # falls back to R2_ACCOUNT_ID
    endpoint_url: str = ""  # falls back to R2_ENDPOINT_URL / S3_ENDPOINT_URL
    session_token: str = ""  # falls back to R2_SESSION_TOKEN / AWS_SESSION_TOKEN
    region: str = ""  # falls back to R2_REGION / AWS_DEFAULT_REGION / "auto"
    prefix: str = ""  # falls back to R2_PREFIX / S3_PREFIX / "tata-1mg"
    public_base_url: str = ""  # falls back to R2_PUBLIC_BASE_URL

    def resolved_endpoint_url(self) -> str | None:
        endpoint = _pick(self.endpoint_url, "R2_ENDPOINT_URL", "S3_ENDPOINT_URL")
        if endpoint:
            return endpoint.rstrip("/")
        account_id = _pick(self.account_id, "R2_ACCOUNT_ID").strip()
        return f"https://{account_id}.r2.cloudflarestorage.com" if account_id else None

    def resolved_prefix(self) -> str:
        return (_pick(self.prefix, "R2_PREFIX", "S3_PREFIX") or DEFAULT_PREFIX).strip("/")

    def resolved_public_base_url(self) -> str:
        return _pick(self.public_base_url, "R2_PUBLIC_BASE_URL")

    def partitions_prefix(self) -> str:
        return f"{self.resolved_prefix()}/partitions/"

    def shards_prefix(self) -> str:
        return f"{self.resolved_prefix()}/shards/"

    def shard_json_key(self, shard_id: str) -> str:
        return f"{self.partitions_prefix()}{shard_id}.json"

    def mapped_urls_key(self) -> str:
        return f"{self.resolved_prefix()}/mapped_urls.json"

    def urls_txt_key(self) -> str:
        return f"{self.resolved_prefix()}/urls.txt"

    def checkpoint_key(self, shard_id: str) -> str:
        return f"{self.resolved_prefix()}/checkpoints/crawl_state_{shard_id}.sqlite"

    def image_prefix(self) -> str:
        return f"{self.resolved_prefix()}/images"

    def raw_prefix(self) -> str:
        return f"{self.resolved_prefix()}/raw"

    def get_client(self):
        """Authenticated boto3 client with bounded timeouts, so a stalled R2 stream fails (and retries) instead of hanging."""
        return boto3.client(
            "s3",
            endpoint_url=self.resolved_endpoint_url(),
            region_name=_pick(self.region, "R2_REGION", "AWS_DEFAULT_REGION") or "auto",
            aws_access_key_id=self.access_key_id,
            aws_secret_access_key=self.secret_access_key,
            aws_session_token=_pick(self.session_token, "R2_SESSION_TOKEN", "AWS_SESSION_TOKEN") or None,
            config=Config(
                signature_version="s3v4",
                max_pool_connections=64,
                connect_timeout=10,
                read_timeout=60,
                retries={"max_attempts": 5, "mode": "standard"},
            ),
        )


class PostgresResource(ConfigurableResource):
    """PostgreSQL holding the Silver (dlt) and Gold (API-serving) schemas."""

    dsn: str = EnvVar("DATABASE_URL")
    silver_schema: str = "pharma"
    gold_schema: str = "gold"
    api_role_name: str = "pharma_api_ro"
    api_role_password: str = ""
    ensure_api_role: bool = True

    def resolved_api_role_password(self) -> str | None:
        return _pick(self.api_role_password, "API_DB_PASSWORD") or None
