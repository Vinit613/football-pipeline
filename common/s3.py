"""S3-compatible object-store access via boto3.

Locally this is pointed at MinIO through ``S3_ENDPOINT_URL``. To run against
real AWS S3, unset that env var (or set it empty) and supply AWS credentials --
no other code change is required. This is the single seam that makes the
storage layer "shaped like AWS".
"""
from __future__ import annotations

import io
import json
from typing import Iterator, Optional

import boto3
from botocore.client import Config
from botocore.exceptions import ClientError

from config import settings


def get_s3_client():
    cfg = settings.S3
    return boto3.client(
        "s3",
        endpoint_url=cfg.endpoint_url,  # None => real AWS
        aws_access_key_id=cfg.access_key,
        aws_secret_access_key=cfg.secret_key,
        region_name=cfg.region,
        config=Config(signature_version="s3v4", s3={"addressing_style": "path"}),
    )


def ensure_bucket(bucket: Optional[str] = None) -> str:
    bucket = bucket or settings.S3.raw_bucket
    client = get_s3_client()
    try:
        client.head_bucket(Bucket=bucket)
    except ClientError:
        client.create_bucket(Bucket=bucket)
    return bucket


def object_exists(key: str, bucket: Optional[str] = None) -> bool:
    bucket = bucket or settings.S3.raw_bucket
    client = get_s3_client()
    try:
        client.head_object(Bucket=bucket, Key=key)
        return True
    except ClientError as exc:
        if exc.response["Error"]["Code"] in ("404", "NoSuchKey", "NotFound"):
            return False
        raise


def head_object(key: str, bucket: Optional[str] = None) -> Optional[dict]:
    bucket = bucket or settings.S3.raw_bucket
    client = get_s3_client()
    try:
        return client.head_object(Bucket=bucket, Key=key)
    except ClientError as exc:
        if exc.response["Error"]["Code"] in ("404", "NoSuchKey", "NotFound"):
            return None
        raise


def put_json(key: str, obj, bucket: Optional[str] = None) -> int:
    """Serialize obj to JSON and store it. Returns bytes written."""
    bucket = bucket or settings.S3.raw_bucket
    body = json.dumps(obj, ensure_ascii=False).encode("utf-8")
    get_s3_client().put_object(Bucket=bucket, Key=key, Body=body, ContentType="application/json")
    return len(body)


def put_bytes(key: str, body: bytes, content_type: str = "application/octet-stream",
              bucket: Optional[str] = None) -> int:
    bucket = bucket or settings.S3.raw_bucket
    get_s3_client().put_object(Bucket=bucket, Key=key, Body=body, ContentType=content_type)
    return len(body)


def get_json(key: str, bucket: Optional[str] = None):
    bucket = bucket or settings.S3.raw_bucket
    resp = get_s3_client().get_object(Bucket=bucket, Key=key)
    return json.loads(resp["Body"].read())


def get_bytes(key: str, bucket: Optional[str] = None) -> bytes:
    bucket = bucket or settings.S3.raw_bucket
    resp = get_s3_client().get_object(Bucket=bucket, Key=key)
    return resp["Body"].read()


def list_keys(prefix: str, bucket: Optional[str] = None) -> Iterator[str]:
    bucket = bucket or settings.S3.raw_bucket
    client = get_s3_client()
    paginator = client.get_paginator("list_objects_v2")
    for page in paginator.paginate(Bucket=bucket, Prefix=prefix):
        for item in page.get("Contents", []):
            yield item["Key"]
