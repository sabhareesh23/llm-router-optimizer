"""Connection helpers: PostgreSQL (with retry/backoff) and MinIO (boto3)."""
from __future__ import annotations

import logging
import time
from typing import Callable

import boto3
import psycopg2
from botocore.client import Config as BotoConfig
from botocore.exceptions import ClientError

from pipeline import config

log = logging.getLogger(__name__)


class SourceUnavailable(RuntimeError):
    """Raised when the source PostgreSQL stays unreachable after all retries."""


def warehouse_conn():
    conn = psycopg2.connect(connect_timeout=10, application_name="llm-pipeline", **config.WAREHOUSE_PG)
    return conn


def source_conn_once():
    return psycopg2.connect(
        connect_timeout=config.SOURCE_CONNECT_TIMEOUT,
        application_name="llm-pipeline",
        **config.SOURCE_PG,
    )


def with_retries(fn: Callable, *, attempts: int | None = None, base_delay: float | None = None,
                 what: str = "operation", events: list | None = None):
    """Run fn() with exponential backoff (2s, 4s, 8s ...). Re-raises the last error."""
    attempts = attempts or config.SOURCE_RETRY_ATTEMPTS
    base_delay = config.SOURCE_RETRY_BASE_SECONDS if base_delay is None else base_delay
    last_exc: Exception | None = None
    for attempt in range(1, attempts + 1):
        try:
            return fn()
        except (psycopg2.OperationalError, psycopg2.InterfaceError) as exc:
            last_exc = exc
            msg = f"{what}: attempt {attempt}/{attempts} failed ({str(exc).strip().splitlines()[0]})"
            log.warning(msg)
            if events is not None:
                events.append(msg)
            if attempt < attempts:
                time.sleep(base_delay * (2 ** (attempt - 1)))
    raise SourceUnavailable(f"{what} unavailable after {attempts} attempts") from last_exc


def source_conn_with_retry(events: list | None = None):
    return with_retries(source_conn_once, what="source PostgreSQL connect", events=events)


# ------------------------------------------------------------------- MinIO --
def s3_client():
    return boto3.client(
        "s3",
        endpoint_url=config.S3_ENDPOINT,
        aws_access_key_id=config.S3_ACCESS_KEY,
        aws_secret_access_key=config.S3_SECRET_KEY,
        region_name="us-east-1",
        config=BotoConfig(signature_version="s3v4", retries={"max_attempts": 3},
                          connect_timeout=5, read_timeout=60),
    )


def ensure_bucket(s3, bucket: str = config.S3_BUCKET, wait_seconds: int = 60) -> None:
    """Create the bucket if missing; waits for MinIO to come up first."""
    deadline = time.time() + wait_seconds
    while True:
        try:
            s3.head_bucket(Bucket=bucket)
            return
        except ClientError as exc:
            code = exc.response.get("Error", {}).get("Code", "")
            if code in ("404", "NoSuchBucket", "NotFound"):
                s3.create_bucket(Bucket=bucket)
                log.info("created bucket s3://%s", bucket)
                return
            raise
        except Exception as exc:  # endpoint not up yet
            if time.time() > deadline:
                raise
            log.info("waiting for MinIO at %s (%s)", config.S3_ENDPOINT, exc.__class__.__name__)
            time.sleep(3)


def list_objects(s3, bucket: str = config.S3_BUCKET, prefix: str = config.S3_PREFIX):
    """Yield {'Key', 'ETag', 'Size'} for every object below the prefix."""
    paginator = s3.get_paginator("list_objects_v2")
    for page in paginator.paginate(Bucket=bucket, Prefix=prefix):
        for obj in page.get("Contents", []):
            yield obj
