import csv
import io
import json
import logging
import os
import tempfile
from pathlib import Path
from urllib.parse import quote, unquote_plus
from uuid import UUID

import boto3
import duckdb


logger = logging.getLogger(__name__)
logger.setLevel(logging.INFO)
MAX_FILE_SIZE = 10 * 1024 * 1024
FIELDS = ["id", "nome", "cidade"]


class InvalidData(ValueError):
    pass


def parse_csv(content):
    try:
        text = content.decode("utf-8-sig")
        reader = csv.DictReader(io.StringIO(text, newline=""), strict=True)
        if reader.fieldnames != FIELDS:
            raise InvalidData("O CSV deve ter as colunas id,nome,cidade nessa ordem.")
        valid = []
        invalid = []
        for row in reader:
            line = reader.line_num
            try:
                identifier = int(row["id"])
                if not 0 < identifier <= 9223372036854775807 or not row["nome"] or not row["cidade"] or None in row:
                    raise ValueError
                valid.append((identifier, row["nome"].strip(), row["cidade"].strip()))
                if not valid[-1][1] or not valid[-1][2]:
                    valid.pop()
                    raise ValueError
            except (ValueError, TypeError):
                invalid.append({"line": line, "reason": "id, nome ou cidade inválido"})
        return valid, invalid
    except (UnicodeDecodeError, csv.Error) as exc:
        raise InvalidData(f"CSV inválido: {exc}") from exc


def parquet_bytes(rows):
    with tempfile.TemporaryDirectory() as directory:
        csv_path = Path(directory) / "clientes.csv"
        parquet_path = Path(directory) / "clientes.parquet"
        with csv_path.open("w", encoding="utf-8", newline="") as file:
            writer = csv.writer(file)
            writer.writerow(FIELDS)
            writer.writerows(rows)
        with duckdb.connect() as connection:
            connection.read_csv(
                str(csv_path),
                header=True,
                dtype={"id": "BIGINT", "nome": "VARCHAR", "cidade": "VARCHAR"},
            ).write_parquet(str(parquet_path))
        return parquet_path.read_bytes()


def put_json(s3, bucket, key, value):
    s3.put_object(
        Bucket=bucket,
        Key=key,
        Body=json.dumps(value, ensure_ascii=False).encode("utf-8"),
        ContentType="application/json",
    )


def process_record(s3, bucket, record):
    source = record.get("s3")
    if source is None:
        raise ValueError("SQS message does not contain an S3 event")
    source_bucket = source["bucket"]["name"]
    source_key = unquote_plus(source["object"]["key"])
    parts = source_key.split("/")
    run_id = None
    if len(parts) == 3 and parts[0] == "uploads":
        try:
            run_id = str(UUID(parts[1]))
        except ValueError:
            pass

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

    status_key = f"runs/{run_id}.json"
    status = json.loads(s3.get_object(Bucket=bucket, Key=status_key)["Body"].read())
    if status["status"] in ("concluido", "concluido_com_erros", "falhou"):
        return
    status["status"] = "processando"
    put_json(s3, bucket, status_key, status)
    try:
        response = s3.get_object(Bucket=source_bucket, Key=source_key)
        if response["ContentLength"] > MAX_FILE_SIZE:
            raise InvalidData("Arquivo excede o limite de 10 MiB.")
        rows, invalid = parse_csv(response["Body"].read())
        output_key = f"processed/clientes/{run_id}.parquet"
        s3.put_object(Bucket=bucket, Key=output_key, Body=parquet_bytes(rows))
        if invalid:
            put_json(s3, bucket, f"quarantine/{run_id}.json", invalid)
        status.update(
            status="concluido_com_erros" if invalid else "concluido",
            valid_rows=len(rows),
            invalid_rows=len(invalid),
            output_key=output_key,
            errors=invalid[:20],
        )
    except InvalidData as exc:
        status.update(status="falhou", error=str(exc))
    except Exception:
        logger.exception("Falha ao processar ingestão %s; a mensagem será reenviada", run_id)
        status["status"] = "tentando_novamente"
        put_json(s3, bucket, status_key, status)
        raise
    put_json(s3, bucket, status_key, status)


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
            process_record(s3, bucket, record)
            processed_count += 1
    return {"processed_events": processed_count}
