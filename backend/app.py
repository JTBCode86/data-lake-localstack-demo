import hashlib
import json
import logging
import os
import tempfile
import threading
from contextlib import asynccontextmanager
from datetime import date, datetime, timezone
from decimal import Decimal, localcontext
from pathlib import Path
from typing import Literal
from urllib.parse import unquote_plus
from uuid import UUID, uuid4

import boto3
import duckdb
from botocore.exceptions import BotoCoreError, ClientError
from fastapi import FastAPI, File, Form, HTTPException, UploadFile
from fastapi.responses import FileResponse
from pydantic import BaseModel

from backend import store
from pipeline.transform import CONTRACTS


logger = logging.getLogger(__name__)


@asynccontextmanager
async def lifespan(_app):
    store.initialize()
    store.interrupt_open()
    yield


app = FastAPI(title="Data Lake local", lifespan=lifespan)
RAW_BUCKET = "lake-raw"
PROCESSED_BUCKET = "lake-processed"
MAX_FILE_SIZE = 10 * 1024 * 1024
RESTORE_KEY = "state/sqlite-generation"
process_lock = threading.RLock()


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


def read_run(run_id):
    run = store.get(str(run_id))
    if run is None:
        raise HTTPException(status_code=404, detail="Ingestão não encontrada.")
    return run


def verify_pipeline_ready(s3):
    s3.head_bucket(Bucket=RAW_BUCKET)
    s3.head_bucket(Bucket=PROCESSED_BUCKET)
    function = aws_client("lambda")
    config = function.get_function_configuration(FunctionName="lake-file-processor")
    mappings = function.list_event_source_mappings(FunctionName="lake-file-processor")
    if config["State"] != "Active" or not any(
        mapping["State"] == "Enabled" for mapping in mappings["EventSourceMappings"]
    ):
        raise HTTPException(status_code=503, detail="Pipeline ainda inicializando.")


def mirror_run(s3, run, restore_raw=False):
    details = dict(run["details"])
    if run["status"] == "espelhando":
        details["status"] = run["result_status"]
    if run["output"] is not None:
        s3.put_object(Bucket=PROCESSED_BUCKET, Key=details["output_key"], Body=run["output"])
    if run["quarantine"] is not None:
        s3.put_object(
            Bucket=PROCESSED_BUCKET,
            Key=f"quarantine/{details['id']}.json",
            Body=run["quarantine"].encode("utf-8"),
            ContentType="application/json",
        )
    write_status(s3, details)
    if restore_raw:
        s3.put_object(Bucket=RAW_BUCKET, Key=details["source_key"], Body=run["raw"], ContentType="text/csv")


def mirror_curated(s3):
    content = store.curated()
    if content is not None:
        s3.put_object(Bucket=PROCESSED_BUCKET, Key="curated/pedidos.parquet", Body=content)


def ensure_restored():
    with process_lock:
        s3 = s3_client()
        verify_pipeline_ready(s3)
        expected = store.generation()
        try:
            actual = s3.get_object(Bucket=PROCESSED_BUCKET, Key=RESTORE_KEY)["Body"].read().decode("utf-8")
        except ClientError as exc:
            if exc.response["Error"]["Code"] not in ("NoSuchKey", "404"):
                raise
            actual = None
        if actual == expected:
            return
        logger.info("Restaurando espelho S3 a partir do SQLite")
        store.interrupt_open()
        expected = store.generation()
        for run_id in store.all_run_ids():
            mirror_run(s3, read_run(run_id), restore_raw=True)
        mirror_curated(s3)
        s3.put_object(Bucket=PROCESSED_BUCKET, Key=RESTORE_KEY, Body=expected.encode("utf-8"))


@app.get("/", include_in_schema=False)
def index():
    return FileResponse(Path(__file__).parent / "static" / "index.html")


@app.get("/api/health")
def health():
    try:
        ensure_restored()
    except (BotoCoreError, ClientError) as exc:
        logger.exception("LocalStack indisponível")
        raise HTTPException(status_code=503, detail="LocalStack indisponível.") from exc
    return {"status": "ok"}


@app.get("/api/contracts")
def contracts():
    return CONTRACTS


@app.get("/api/queues")
def queues():
    try:
        ensure_restored()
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


@app.post("/api/queues/dlq/retry", status_code=202)
def retry_dead_letter():
    prepared = []
    sent = False
    try:
        ensure_restored()
        sqs = aws_client("sqs")
        dlq_url = sqs.get_queue_url(QueueName="lake-file-events-dlq")["QueueUrl"]
        queue_url = sqs.get_queue_url(QueueName="lake-file-events")["QueueUrl"]
        messages = sqs.receive_message(
            QueueUrl=dlq_url, MaxNumberOfMessages=1, MessageAttributeNames=["All"]
        ).get("Messages", [])
        if not messages:
            raise HTTPException(status_code=404, detail="Não há mensagens disponíveis na fila de falhas.")
        message = messages[0]
        for run_id in message_run_ids(message["Body"]):
            run = store.get(run_id)
            if run is not None and run["status"] in store.RECOVERABLE:
                store.prepare_retry(run_id)
                prepared.append(run_id)
        request = {"QueueUrl": queue_url, "MessageBody": message["Body"]}
        if message.get("MessageAttributes"):
            request["MessageAttributes"] = message["MessageAttributes"]
        sqs.send_message(**request)
        sent = True
        sqs.delete_message(QueueUrl=dlq_url, ReceiptHandle=message["ReceiptHandle"])
        return {"message": "Mensagem reenviada para processamento."}
    except (BotoCoreError, ClientError) as exc:
        if not sent:
            for run_id in prepared:
                store.retry_failed(run_id, "Falha ao reenviar mensagem da DLQ.")
        logger.exception("Falha ao reenviar mensagem da fila de falhas")
        raise HTTPException(status_code=503, detail="Falha ao reenviar mensagem da fila de falhas.") from exc


def message_run_ids(body):
    try:
        notification = json.loads(body)
        records = notification["Records"]
        result = []
        for record in records:
            source = record["s3"]
            parts = unquote_plus(source["object"]["key"]).split("/")
            if source["bucket"]["name"] == RAW_BUCKET and len(parts) == 3 and parts[0] == "uploads":
                result.append(str(UUID(parts[1])))
        return result
    except (ValueError, KeyError, TypeError):
        logger.warning("Mensagem da DLQ sem identificação de ingestão; reenviando o conteúdo original.")
        return []


@app.post("/api/ingestions", status_code=202)
async def upload(file: UploadFile = File(...), dataset: Literal["clientes", "pedidos"] = Form("clientes")):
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
        "dataset": dataset,
        "contract_version": CONTRACTS[dataset]["version"],
        "source_key": f"uploads/{run_id}/{dataset}.csv",
        "size": len(content),
    }
    try:
        with process_lock:
            ensure_restored()
            store.create(status, content)
            s3 = s3_client()
            write_status(s3, status)
            s3.put_object(Bucket=RAW_BUCKET, Key=status["source_key"], Body=content, ContentType="text/csv")
    except (BotoCoreError, ClientError) as exc:
        store.retry_failed(run_id, "Falha ao enviar o arquivo ao S3.")
        logger.exception("Falha ao enviar ingestão %s", run_id)
        raise HTTPException(status_code=503, detail=f"Falha ao enviar ingestão {run_id}.") from exc
    return status


@app.get("/api/ingestions")
def list_ingestions():
    return store.list_details()


@app.get("/api/ingestions/{run_id}")
def get_ingestion(run_id: UUID):
    details = read_run(run_id)["details"]
    details["failure_history"] = store.failures(run_id)
    details["events"] = store.events(run_id)
    return details


@app.get("/api/ingestions/{run_id}/preview")
def preview(run_id: UUID):
    run = read_run(run_id)
    if run["status"] not in ("concluido", "concluido_com_erros"):
        raise HTTPException(status_code=409, detail="Ingestão ainda não concluída.")
    if run["output"] is None:
        raise HTTPException(status_code=503, detail="Resultado da ingestão indisponível.")
    with tempfile.TemporaryDirectory() as directory:
        path = Path(directory) / "data.parquet"
        path.write_bytes(run["output"])
        with duckdb.connect() as connection:
            result = connection.execute("SELECT * FROM read_parquet(?) LIMIT 20", [str(path)])
            columns = [column[0] for column in result.description]
            rows = result.fetchall()
    return {
        "rows": [
            {name: str(value) if isinstance(value, (date, Decimal)) else value for name, value in zip(columns, row)}
            for row in rows
        ]
    }


@app.post("/api/ingestions/{run_id}/retry", status_code=202)
def retry_ingestion(run_id: UUID):
    try:
        with process_lock:
            ensure_restored()
            run = read_run(run_id)
            try:
                details = store.prepare_retry(str(run_id))
            except ValueError as exc:
                raise HTTPException(status_code=409, detail=str(exc)) from exc
            s3_client().put_object(
                Bucket=RAW_BUCKET, Key=details["source_key"], Body=run["raw"], ContentType="text/csv"
            )
        return details
    except (BotoCoreError, ClientError) as exc:
        store.retry_failed(str(run_id), "Falha ao reenviar o arquivo ao S3.")
        logger.exception("Falha ao reenviar ingestão %s", run_id)
        raise HTTPException(status_code=503, detail="Falha ao reenviar ingestão.") from exc


@app.get("/api/metrics")
def metrics():
    with process_lock:
        return calculate_metrics()


def calculate_metrics():
    statuses = store.list_details()
    valid = sum(item.get("valid_rows", 0) for item in statuses)
    invalid = sum(item.get("invalid_rows", 0) for item in statuses)
    durations = [item["duration_ms"] for item in statuses if "duration_ms" in item]
    result = {
        "clientes": store.customer_count(),
        "pedidos": 0,
        "pedidos_pendentes": store.pending_count(),
        "receita": "0.00",
        "ticket_medio": "0.00",
        "por_cidade": [],
        "por_data": [],
        "linhas_validas": valid,
        "linhas_invalidas": invalid,
        "pedidos_duplicados": sum(item.get("duplicate_rows", 0) for item in statuses),
        "taxa_validas": round(valid * 100 / (valid + invalid), 1) if valid + invalid else None,
        "ingestoes_com_falha": sum(item["status"] in ("falhou", "na_dlq", "interrompido") for item in statuses),
        "duracao_media_ms": round(sum(durations) / len(durations)) if durations else None,
    }
    content = store.curated()
    if content is None:
        return result
    with tempfile.TemporaryDirectory() as directory:
        path = Path(directory) / "curated.parquet"
        path.write_bytes(content)
        with duckdb.connect() as db:
            count, total = db.execute(
                "SELECT COUNT(*), COALESCE(SUM(CAST(valor AS DECIMAL(38,2))), 0) FROM read_parquet(?)",
                [str(path)],
            ).fetchone()
            cities = db.execute(
                "SELECT cidade, COUNT(*), SUM(CAST(valor AS DECIMAL(38,2))) AS total "
                "FROM read_parquet(?) GROUP BY cidade ORDER BY total DESC, cidade LIMIT 10",
                [str(path)],
            ).fetchall()
            dates = db.execute(
                "SELECT CAST(data AS VARCHAR), COUNT(*), SUM(CAST(valor AS DECIMAL(38,2))) "
                "FROM read_parquet(?) GROUP BY data ORDER BY data DESC LIMIT 12",
                [str(path)],
            ).fetchall()
    with localcontext() as context:
        context.prec = 50
        result.update(
            pedidos=count,
            receita=f"{total:.2f}",
            ticket_medio=f"{total / count:.2f}" if count else "0.00",
            por_cidade=[{"cidade": city, "pedidos": number, "receita": f"{amount:.2f}"}
                        for city, number, amount in cities],
            por_data=[{"data": day, "pedidos": number, "receita": f"{amount:.2f}"}
                      for day, number, amount in reversed(dates)],
        )
    return result


class EventData(BaseModel):
    source_bucket: str
    source_key: str
    sha256: str


class AttemptData(BaseModel):
    attempt: int
    error: str


@app.post("/internal/ingestions/{run_id}/process", include_in_schema=False)
def process_event(run_id: UUID, event: EventData):
    with process_lock:
        run = read_run(run_id)
        if (
            event.source_bucket != RAW_BUCKET
            or event.source_key != run["details"]["source_key"]
            or event.sha256 != hashlib.sha256(run["raw"]).hexdigest()
        ):
            raise HTTPException(status_code=409, detail="O evento não corresponde ao arquivo persistido.")
        details = store.process(str(run_id))
        if details["status"] in store.RECOVERABLE:
            return {"status": details["status"], "ignored": True}
        if details["status"] in ("concluido", "concluido_com_erros"):
            return details
        try:
            s3 = s3_client()
            mirror_run(s3, read_run(run_id))
            mirror_curated(s3)
            return store.mark_mirrored(str(run_id))
        except (BotoCoreError, ClientError) as exc:
            logger.exception("Falha ao espelhar ingestão %s", run_id)
            raise HTTPException(status_code=503, detail="Falha ao espelhar ingestão.") from exc


@app.post("/internal/ingestions/{run_id}/attempt", include_in_schema=False)
def record_attempt(run_id: UUID, attempt: AttemptData):
    if attempt.attempt < 1:
        raise HTTPException(status_code=400, detail="Número de tentativa inválido.")
    read_run(run_id)
    store.mark_attempt(str(run_id), attempt.attempt, attempt.error)
    return {"recorded": True}
