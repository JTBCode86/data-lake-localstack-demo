import json
import logging
import os
import tempfile
from datetime import datetime, timezone
from pathlib import Path
from uuid import UUID, uuid4

import boto3
import duckdb
from botocore.exceptions import BotoCoreError, ClientError
from fastapi import FastAPI, File, HTTPException, UploadFile
from fastapi.responses import FileResponse


logger = logging.getLogger(__name__)
app = FastAPI(title="Data Lake local")
RAW_BUCKET = "lake-raw"
PROCESSED_BUCKET = "lake-processed"
MAX_FILE_SIZE = 10 * 1024 * 1024


def aws_client(service):
    return boto3.client(
        service,
        endpoint_url=os.environ.get("AWS_ENDPOINT_URL", "http://localhost:4566"),
        region_name=os.environ.get("AWS_DEFAULT_REGION", "us-east-1"),
    )


def s3_client():
    return aws_client("s3")


def write_status(s3, status):
    s3.put_object(
        Bucket=PROCESSED_BUCKET,
        Key=f"runs/{status['id']}.json",
        Body=json.dumps(status, ensure_ascii=False).encode("utf-8"),
        ContentType="application/json",
    )


def read_status(s3, run_id):
    try:
        body = s3.get_object(Bucket=PROCESSED_BUCKET, Key=f"runs/{run_id}.json")["Body"]
        return json.loads(body.read())
    except ClientError as exc:
        if exc.response["Error"]["Code"] in ("NoSuchKey", "404"):
            raise HTTPException(status_code=404, detail="Ingestão não encontrada.") from exc
        raise


@app.get("/", include_in_schema=False)
def index():
    return FileResponse(Path(__file__).parent / "static" / "index.html")


@app.get("/api/health")
def health():
    try:
        s3 = s3_client()
        s3.head_bucket(Bucket=RAW_BUCKET)
        s3.head_bucket(Bucket=PROCESSED_BUCKET)
        function = aws_client("lambda")
        config = function.get_function_configuration(FunctionName="lake-file-processor")
        mappings = function.list_event_source_mappings(FunctionName="lake-file-processor")
        if config["State"] != "Active" or not any(
            mapping["State"] == "Enabled" for mapping in mappings["EventSourceMappings"]
        ):
            raise HTTPException(status_code=503, detail="Pipeline ainda inicializando.")
    except (BotoCoreError, ClientError) as exc:
        logger.exception("LocalStack indisponível")
        raise HTTPException(status_code=503, detail="LocalStack indisponível.") from exc
    return {"status": "ok"}


@app.get("/api/queues")
def queues():
    try:
        sqs = aws_client("sqs")
        result = {}
        for name in ("lake-file-events", "lake-file-events-dlq"):
            url = sqs.get_queue_url(QueueName=name)["QueueUrl"]
            attributes = sqs.get_queue_attributes(
                QueueUrl=url,
                AttributeNames=["ApproximateNumberOfMessages", "ApproximateNumberOfMessagesNotVisible"],
            )["Attributes"]
            result[name] = {
                "waiting": int(attributes.get("ApproximateNumberOfMessages", 0)),
                "in_flight": int(attributes.get("ApproximateNumberOfMessagesNotVisible", 0)),
            }
        return result
    except (BotoCoreError, ClientError) as exc:
        logger.exception("Falha ao consultar filas")
        raise HTTPException(status_code=503, detail="Falha ao consultar filas.") from exc


@app.post("/api/ingestions", status_code=202)
async def upload(file: UploadFile = File(...)):
    filename = file.filename or ""
    if not filename.lower().endswith(".csv"):
        raise HTTPException(status_code=400, detail="Envie um arquivo CSV.")
    content = await file.read(MAX_FILE_SIZE + 1)
    if not content or len(content) > MAX_FILE_SIZE:
        raise HTTPException(status_code=400, detail="O arquivo deve ter entre 1 byte e 10 MiB.")
    run_id = str(uuid4())
    status = {
        "id": run_id,
        "filename": filename[:255],
        "created_at": datetime.now(timezone.utc).isoformat(),
        "status": "recebido",
        "source_key": f"uploads/{run_id}/clientes.csv",
        "size": len(content),
    }
    s3 = s3_client()
    try:
        write_status(s3, status)
        s3.put_object(Bucket=RAW_BUCKET, Key=status["source_key"], Body=content, ContentType="text/csv")
    except (BotoCoreError, ClientError) as exc:
        logger.exception("Falha ao enviar ingestão %s", run_id)
        raise HTTPException(status_code=503, detail=f"Falha ao enviar ingestão {run_id}.") from exc
    return status


@app.get("/api/ingestions")
def list_ingestions():
    s3 = s3_client()
    try:
        paginator = s3.get_paginator("list_objects_v2")
        statuses = []
        for page in paginator.paginate(Bucket=PROCESSED_BUCKET, Prefix="runs/"):
            for item in page.get("Contents", []):
                body = s3.get_object(Bucket=PROCESSED_BUCKET, Key=item["Key"])["Body"]
                statuses.append(json.loads(body.read()))
        return sorted(statuses, key=lambda status: status["created_at"], reverse=True)
    except (BotoCoreError, ClientError) as exc:
        logger.exception("Falha ao consultar ingestões")
        raise HTTPException(status_code=503, detail="Falha ao consultar ingestões.") from exc


@app.get("/api/ingestions/{run_id}")
def get_ingestion(run_id: UUID):
    try:
        return read_status(s3_client(), run_id)
    except (BotoCoreError, ClientError) as exc:
        logger.exception("Falha ao consultar ingestão %s", run_id)
        raise HTTPException(status_code=503, detail="Falha ao consultar ingestão.") from exc


@app.get("/api/ingestions/{run_id}/preview")
def preview(run_id: UUID):
    s3 = s3_client()
    try:
        status = read_status(s3, run_id)
        if status["status"] not in ("concluido", "concluido_com_erros"):
            raise HTTPException(status_code=409, detail="Ingestão ainda não concluída.")
        data = s3.get_object(Bucket=PROCESSED_BUCKET, Key=status["output_key"])["Body"].read()
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "data.parquet"
            path.write_bytes(data)
            with duckdb.connect() as connection:
                rows = connection.execute("SELECT id, nome, cidade FROM read_parquet(?) LIMIT 20", [str(path)]).fetchall()
        return {"rows": [dict(zip(("id", "nome", "cidade"), row)) for row in rows]}
    except (BotoCoreError, ClientError) as exc:
        logger.exception("Falha ao consultar prévia da ingestão %s", run_id)
        raise HTTPException(status_code=503, detail="Falha ao consultar prévia.") from exc
