import hashlib
import json
import logging
import os
from urllib.parse import quote, unquote_plus
from urllib.request import Request, urlopen
from uuid import UUID

import boto3


logger = logging.getLogger(__name__)
logger.setLevel(logging.INFO)
MAX_FILE_SIZE = 10 * 1024 * 1024


def put_json(s3, bucket, key, value):
    s3.put_object(
        Bucket=bucket,
        Key=key,
        Body=json.dumps(value, ensure_ascii=False).encode("utf-8"),
        ContentType="application/json",
    )


def ingestion_id(record):
    source = record.get("s3")
    if source is None:
        raise ValueError("SQS message does not contain an S3 event")
    source_key = unquote_plus(source["object"]["key"])
    parts = source_key.split("/")
    if len(parts) != 3 or parts[0] != "uploads":
        return None
    try:
        return str(UUID(parts[1]))
    except ValueError:
        return None


def post_backend(path, value, timeout=100):
    request = Request(
        os.environ["BACKEND_URL"].rstrip("/") + path,
        data=json.dumps(value).encode("utf-8"),
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    with urlopen(request, timeout=timeout) as response:
        return json.load(response)


def process_record(s3, bucket, record):
    run_id = ingestion_id(record)
    source = record["s3"]
    source_bucket = source["bucket"]["name"]
    source_key = unquote_plus(source["object"]["key"])
    metadata = {
        "source_bucket": source_bucket,
        "source_key": source_key,
        "size": source["object"].get("size"),
        "event_name": record.get("eventName"),
        "event_time": record.get("eventTime"),
    }
    metadata_key = f"events/{quote(source_bucket, safe='')}/{quote(source_key, safe='/')}.json"
    put_json(s3, bucket, metadata_key, metadata)
    if run_id is None:
        logger.info("Evento sem identificador de ingestão: %s", source_key)
        return
    response = s3.get_object(Bucket=source_bucket, Key=source_key)
    if response["ContentLength"] > MAX_FILE_SIZE:
        raise ValueError("Arquivo excede o limite de 10 MiB.")
    digest = hashlib.sha256(response["Body"].read()).hexdigest()
    post_backend(f"/internal/ingestions/{run_id}/process", {
        "source_bucket": source_bucket,
        "source_key": source_key,
        "sha256": digest,
    })


def lambda_handler(event, context):
    s3 = boto3.client(
        "s3",
        endpoint_url=os.environ.get("AWS_ENDPOINT_URL"),
        region_name=os.environ.get("AWS_DEFAULT_REGION", "us-east-1"),
    )
    bucket = os.environ["PROCESSED_BUCKET"]
    processed_count = 0
    for queue_record in event["Records"]:
        notification = json.loads(queue_record["body"])
        if notification.get("Event") == "s3:TestEvent":
            continue
        if not isinstance(notification.get("Records"), list) or not notification["Records"]:
            raise ValueError("SQS message does not contain S3 records")
        for record in notification["Records"]:
            try:
                process_record(s3, bucket, record)
            except Exception as exc:
                logger.exception("Falha ao processar evento; a mensagem será reenviada")
                run_id = ingestion_id(record)
                if run_id is not None:
                    try:
                        attempt = int(queue_record.get("attributes", {}).get("ApproximateReceiveCount", "1"))
                        post_backend(
                            f"/internal/ingestions/{run_id}/attempt",
                            {"attempt": attempt, "error": f"{type(exc).__name__}: {exc}"},
                            timeout=5,
                        )
                    except Exception:
                        logger.exception("Não foi possível registrar a falha da ingestão %s", run_id)
                raise
            processed_count += 1
    return {"processed_events": processed_count}
