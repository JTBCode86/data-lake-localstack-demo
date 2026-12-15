import hashlib
import importlib.util
import io
import json
from datetime import date
from decimal import Decimal
from pathlib import Path
from urllib.error import URLError
from uuid import uuid4
from zipfile import ZipFile

import duckdb
import httpx
import pytest
from botocore.exceptions import ClientError
from fastapi.testclient import TestClient

from backend import app as backend
from backend import store
from pipeline import transform


spec = importlib.util.spec_from_file_location("lake_handler", Path(__file__).parents[1] / "lambda" / "handler.py")
handler = importlib.util.module_from_spec(spec)
spec.loader.exec_module(handler)
ensure_restored = backend.ensure_restored


class FakeS3:
    def __init__(self):
        self.objects = {}

    def put_object(self, Bucket, Key, Body, **kwargs):
        self.objects[Bucket, Key] = Body

    def head_bucket(self, Bucket):
        return {}

    def get_object(self, Bucket, Key):
        try:
            body = self.objects[Bucket, Key]
        except KeyError as exc:
            raise ClientError({"Error": {"Code": "NoSuchKey", "Message": "missing"}}, "GetObject") from exc
        return {"Body": io.BytesIO(body), "ContentLength": len(body)}


@pytest.fixture(autouse=True)
def database(tmp_path, monkeypatch):
    monkeypatch.setenv("DATA_LAKE_DB", str(tmp_path / "lake.sqlite"))
    store.initialize()
    monkeypatch.setattr(backend, "ensure_restored", lambda: None)


@pytest.fixture
def s3(monkeypatch):
    client = FakeS3()
    monkeypatch.setattr(backend, "s3_client", lambda: client)

    def post_backend(path, value, timeout=100):
        response = TestClient(backend.app).post(path, json=value)
        response.raise_for_status()
        return response.json()

    monkeypatch.setattr(handler, "post_backend", post_backend)
    return client


def event(status):
    return {
        "s3": {
            "bucket": {"name": "lake-raw"},
            "object": {"key": status["source_key"], "size": status["size"]},
        },
        "eventName": "ObjectCreated:Put",
        "eventTime": "2026-01-01T00:00:00Z",
    }


def test_health_queues_and_restart_interruption(s3, monkeypatch):
    class Lambda:
        def get_function_configuration(self, **kwargs):
            return {"State": "Active"}

        def list_event_source_mappings(self, **kwargs):
            return {"EventSourceMappings": [{"State": "Enabled"}]}

    class Queue:
        def get_queue_url(self, QueueName):
            return {"QueueUrl": QueueName}

        def get_queue_attributes(self, QueueUrl, AttributeNames):
            if QueueUrl.endswith("-dlq"):
                return {"Attributes": {}}
            return {"Attributes": {"ApproximateNumberOfMessages": "2",
                                   "ApproximateNumberOfMessagesNotVisible": "1"}}

    monkeypatch.setattr(backend, "aws_client", lambda service: Lambda() if service == "lambda" else Queue())
    monkeypatch.setattr(backend, "ensure_restored", ensure_restored)
    with TestClient(backend.app) as client:
        assert client.get("/").status_code == 200
        assert client.get("/api/health").json() == {"status": "ok"}
        queues = client.get("/api/queues").json()
        assert queues["lake-file-events"] == {"waiting": 2, "in_flight": 1}
        assert queues["lake-file-events-dlq"] == {"waiting": 0, "in_flight": 0}
        assert client.get("/api/health").status_code == 200
        run = client.post(
            "/api/ingestions", files={"file": ("clientes.csv", b"id,nome,cidade\n1,Ana,Rio\n")}
        ).json()
    with TestClient(backend.app) as client:
        result = client.get(f"/api/ingestions/{run['id']}").json()
        assert result["status"] == "interrompido"
        assert result["failure_history"][0]["attempt"] == 0
        assert client.get("/api/health").status_code == 200
        mirror = json.loads(s3.objects["lake-processed", f"runs/{run['id']}.json"])
        assert mirror["status"] == "interrompido"


def test_health_and_queues_report_unavailable(monkeypatch):
    def unavailable():
        raise ClientError({"Error": {"Code": "ServiceUnavailable", "Message": "unavailable"}}, "GetObject")

    monkeypatch.setattr(backend, "ensure_restored", unavailable)
    client = TestClient(backend.app)
    assert client.get("/api/health").status_code == 503
    assert client.get("/api/queues").status_code == 503


def test_unready_pipeline_and_s3_restore_error(s3, monkeypatch):
    class Lambda:
        def get_function_configuration(self, **kwargs):
            return {"State": "Pending"}

        def list_event_source_mappings(self, **kwargs):
            return {"EventSourceMappings": []}

    monkeypatch.setattr(backend, "aws_client", lambda service: Lambda())
    monkeypatch.setattr(backend, "ensure_restored", ensure_restored)
    client = TestClient(backend.app)
    assert client.get("/api/health").status_code == 503
    monkeypatch.setattr(backend, "verify_pipeline_ready", lambda _s3: None)

    def denied(**kwargs):
        raise ClientError({"Error": {"Code": "AccessDenied", "Message": "denied"}}, "GetObject")

    monkeypatch.setattr(s3, "get_object", denied)
    assert client.get("/api/health").status_code == 503


def test_aws_client_uses_configured_endpoint(monkeypatch):
    calls = []
    monkeypatch.setenv("AWS_ENDPOINT_URL", "http://example.test:4566")
    monkeypatch.setenv("AWS_DEFAULT_REGION", "us-west-2")
    monkeypatch.setattr(backend.boto3, "client", lambda service, **kwargs: calls.append((service, kwargs)))
    backend.s3_client()
    assert calls == [("s3", {"endpoint_url": "http://example.test:4566", "region_name": "us-west-2"})]


def test_upload_failure_persists_recoverable_original(s3, monkeypatch):
    original_put = s3.put_object

    def fail_raw(Bucket, Key, Body, **kwargs):
        if Bucket == "lake-raw":
            raise ClientError({"Error": {"Code": "ServiceUnavailable", "Message": "unavailable"}}, "PutObject")
        return original_put(Bucket=Bucket, Key=Key, Body=Body, **kwargs)

    monkeypatch.setattr(s3, "put_object", fail_raw)
    client = TestClient(backend.app)
    response = client.post(
        "/api/ingestions", files={"file": ("clientes.csv", b"id,nome,cidade\n1,Ana,Rio\n")}
    )
    assert response.status_code == 503
    run = client.get("/api/ingestions").json()[0]
    assert run["status"] == "interrompido"
    assert store.get(run["id"])["raw"] == b"id,nome,cidade\n1,Ana,Rio\n"
    assert client.post(f"/api/ingestions/{run['id']}/retry").status_code == 503
    result = client.get(f"/api/ingestions/{run['id']}").json()
    assert result["status"] == "interrompido"
    assert len(result["failure_history"]) == 2


def test_missing_ingestion_and_nonrecoverable_retry(s3):
    client = TestClient(backend.app)
    assert client.get("/api/contracts").json()["pedidos"]["columns"] == [
        "id", "cliente_id", "data", "valor"
    ]
    missing = str(uuid4())
    assert client.get(f"/api/ingestions/{missing}").status_code == 404
    assert client.get(f"/api/ingestions/{missing}/preview").status_code == 404
    assert client.post(f"/api/ingestions/{missing}/retry").status_code == 404
    run = client.post(
        "/api/ingestions", files={"file": ("clientes.csv", b"id,nome,cidade\n1,Ana,Rio\n")}
    ).json()
    assert client.post(f"/api/ingestions/{run['id']}/retry").status_code == 409
    metrics = client.get("/api/metrics").json()
    assert metrics["receita"] == "0.00"
    assert metrics["taxa_validas"] is None
    assert metrics["duracao_media_ms"] is None


def test_event_rejects_mismatched_content_and_invalid_attempt(s3):
    client = TestClient(backend.app)
    raw = b"id,nome,cidade\n1,Ana,Rio\n"
    run = client.post("/api/ingestions", files={"file": ("clientes.csv", raw)}).json()
    path = f"/internal/ingestions/{run['id']}"
    payload = {"source_bucket": "lake-raw", "source_key": run["source_key"], "sha256": "wrong"}
    assert client.post(f"{path}/process", json=payload).status_code == 409
    assert client.post(f"{path}/attempt", json={"attempt": 0, "error": "fail"}).status_code == 400
    payload["sha256"] = hashlib.sha256(raw).hexdigest()
    store.mark_attempt(run["id"], 3, "failed")
    assert client.post(f"{path}/process", json=payload).json()["ignored"] is True
    assert client.get(f"/api/ingestions/{run['id']}").json()["status"] == "na_dlq"


def test_upload_process_preview_and_duplicate(s3):
    client = TestClient(backend.app)
    response = client.post(
        "/api/ingestions",
        files={"file": ("clientes.csv", b"id,nome,cidade\n1,Ana,Recife\nx,Bia,Rio\n", "text/csv")},
    )
    assert response.status_code == 202
    status = response.json()
    handler.process_record(s3, "lake-processed", event(status))
    result = client.get(f"/api/ingestions/{status['id']}").json()
    assert result["status"] == "concluido_com_erros"
    assert (result["valid_rows"], result["invalid_rows"]) == (1, 1)
    assert result["contract_version"] == "1.0.0"
    assert result["duration_ms"] >= 0
    assert [item["status"] for item in result["events"]] == [
        "recebido", "processando", "espelhando", "concluido_com_erros"
    ]
    metrics = client.get("/api/metrics").json()
    assert metrics["taxa_validas"] == 50.0
    assert metrics["duracao_media_ms"] == result["duration_ms"]
    assert metrics["ingestoes_com_falha"] == 0
    assert client.get(f"/api/ingestions/{status['id']}/preview").json() == {
        "rows": [{"id": 1, "nome": "Ana", "cidade": "Recife"}]
    }
    assert json.loads(s3.objects["lake-processed", f"quarantine/{status['id']}.json"])[0]["line"] == 3
    handler.process_record(s3, "lake-processed", event(status))
    assert client.get(f"/api/ingestions/{status['id']}").json() == result


def test_orders_pending_duplicates_conflicts_and_metrics(s3):
    client = TestClient(backend.app)

    def ingest(dataset, content):
        response = client.post(
            "/api/ingestions", data={"dataset": dataset}, files={"file": (f"{dataset}.csv", content)}
        )
        assert response.status_code == 202
        run = response.json()
        handler.process_record(s3, "lake-processed", event(run))
        return client.get(f"/api/ingestions/{run['id']}").json()

    content = b"id,cliente_id,data,valor\n1,42,2026-01-02,12.34\n"
    order = ingest("pedidos", content)
    assert order["status"] == "concluido"
    assert client.get(f"/api/ingestions/{order['id']}/preview").json()["rows"] == [
        {"id": 1, "cliente_id": 42, "data": "2026-01-02", "valor": "12.34"}
    ]
    assert client.get("/api/metrics").json()["pedidos_pendentes"] == 1
    ingest("clientes", b"id,nome,cidade\n42,Ana,Recife\n")
    duplicate = ingest("pedidos", content)
    conflict = ingest("pedidos", b"id,cliente_id,data,valor\n1,42,2026-01-02,13.34\n")
    assert duplicate["duplicate_rows"] == 1
    assert conflict["status"] == "concluido_com_erros"
    assert conflict["errors"][0]["line"] == 2
    metrics = client.get("/api/metrics").json()
    assert (metrics["pedidos"], metrics["pedidos_pendentes"], metrics["receita"]) == (1, 0, "12.34")
    assert metrics["por_cidade"] == [{"cidade": "Recife", "pedidos": 1, "receita": "12.34"}]
    assert metrics["pedidos_duplicados"] == 1
    assert metrics["taxa_validas"] == 66.7


def test_restore_preserves_history_and_makes_interrupted_run_recoverable(s3, monkeypatch):
    client = TestClient(backend.app)
    run = client.post(
        "/api/ingestions", files={"file": ("clientes.csv", b"id,nome,cidade\n1,Ana,Rio\n")}
    ).json()
    handler.process_record(s3, "lake-processed", event(run))
    interrupted = client.post(
        "/api/ingestions", files={"file": ("clientes.csv", b"id,nome,cidade\n2,Bia,Rio\n")}
    ).json()
    s3.objects.clear()
    monkeypatch.setattr(backend, "ensure_restored", ensure_restored)
    monkeypatch.setattr(backend, "verify_pipeline_ready", lambda _s3: None)
    backend.ensure_restored()
    assert client.get(f"/api/ingestions/{run['id']}").json()["status"] == "concluido"
    assert client.get(f"/api/ingestions/{interrupted['id']}").json()["status"] == "interrompido"
    assert ("lake-raw", interrupted["source_key"]) in s3.objects
    assert ("lake-processed", f"processed/clientes/{run['id']}.parquet") in s3.objects
    assert client.post(f"/api/ingestions/{interrupted['id']}/retry").status_code == 202
    handler.process_record(s3, "lake-processed", event(interrupted))
    assert client.get(f"/api/ingestions/{interrupted['id']}").json()["status"] == "concluido"


def test_failed_mirror_can_retry_without_applying_order_twice(s3, monkeypatch):
    client = TestClient(backend.app)
    run = client.post(
        "/api/ingestions", data={"dataset": "pedidos"},
        files={"file": ("pedidos.csv", b"id,cliente_id,data,valor\n1,42,2026-01-02,12.34\n")},
    ).json()
    original_put = s3.put_object

    def fail_processed(Bucket, Key, Body, **kwargs):
        if Key.startswith("processed/"):
            raise ClientError({"Error": {"Code": "ServiceUnavailable", "Message": "unavailable"}}, "PutObject")
        return original_put(Bucket=Bucket, Key=Key, Body=Body, **kwargs)

    monkeypatch.setattr(s3, "put_object", fail_processed)
    monkeypatch.setattr(handler.boto3, "client", lambda *args, **kwargs: s3)
    monkeypatch.setenv("PROCESSED_BUCKET", "lake-processed")
    with pytest.raises(httpx.HTTPStatusError, match="503"):
        handler.lambda_handler({
            "Records": [{"body": json.dumps({"Records": [event(run)]}),
                         "attributes": {"ApproximateReceiveCount": "3"}}]
        }, None)
    assert client.get(f"/api/ingestions/{run['id']}").json()["status"] == "na_dlq"
    assert client.get("/api/metrics").json()["ingestoes_com_falha"] == 1
    monkeypatch.setattr(s3, "put_object", original_put)
    assert client.post(f"/api/ingestions/{run['id']}/retry").status_code == 202
    handler.process_record(s3, "lake-processed", event(run))
    result = client.get(f"/api/ingestions/{run['id']}").json()
    assert (result["status"], result["valid_rows"], result["duplicate_rows"]) == ("concluido", 1, 0)
    assert client.get("/api/metrics").json()["pedidos_pendentes"] == 1
    assert client.get("/api/metrics").json()["ingestoes_com_falha"] == 0
    assert [event["status"] for event in result["events"]] == [
        "recebido", "processando", "espelhando", "na_dlq", "recebido", "espelhando", "concluido"
    ]


@pytest.mark.parametrize("data", [b"wrong,header\n1,2\n", b"\xff"])
def test_invalid_file_is_recorded_as_failed(s3, data):
    client = TestClient(backend.app)
    status = client.post("/api/ingestions", files={"file": ("clientes.csv", data)}).json()
    handler.process_record(s3, "lake-processed", event(status))
    result = client.get(f"/api/ingestions/{status['id']}").json()
    assert result["status"] == "falhou"
    assert result["error"]
    assert client.get(f"/api/ingestions/{status['id']}/preview").status_code == 409


def test_bad_row_and_large_id_are_quarantined():
    rows, invalid = transform.parse_csv(b"id,nome,cidade\n1, ,Rio\n9223372036854775808,Ana,Rio\n2,Bia,Rio\n")
    assert rows == [(2, "Bia", "Rio")]
    assert [row["line"] for row in invalid] == [2, 3]


def test_empty_valid_dataset_creates_parquet(tmp_path):
    path = tmp_path / "empty.parquet"
    path.write_bytes(transform.parquet_bytes([]))
    with duckdb.connect() as connection:
        assert connection.execute("SELECT COUNT(*) FROM read_parquet(?)", [str(path)]).fetchone() == (0,)


def test_parquet_preserves_csv_text(tmp_path):
    content = 'id,nome,cidade\n1,"Ana, Maria","São Paulo"\n2,"Bia ""B""","Rio\nCentro"\n'.encode("utf-8")
    rows, invalid = transform.parse_csv(content)
    assert not invalid
    path = tmp_path / "clientes.parquet"
    path.write_bytes(transform.parquet_bytes(rows))
    with duckdb.connect() as connection:
        assert connection.execute("SELECT * FROM read_parquet(?) ORDER BY id", [str(path)]).fetchall() == [
            (1, "Ana, Maria", "São Paulo"),
            (2, 'Bia "B"', "Rio\nCentro"),
        ]


def test_order_validation_and_parquet(tmp_path):
    rows, invalid = transform.parse_orders_csv(
        b"id,cliente_id,data,valor\n"
        b"1,2,2026-01-31,10.50\n"
        b"2,0,2026-01-31,10.50\n"
        b"3,2,2026-02-30,10.50\n"
        b"4,2,2026-01-31,1.234\n"
        b"5,2,2026-01-31,0\n"
        b"6,2,2026-01-31,9999999999999999.99\n"
    )
    assert rows == [
        (1, 2, "2026-01-31", Decimal("10.50")),
        (6, 2, "2026-01-31", Decimal("9999999999999999.99")),
    ]
    assert [row["line"] for row in invalid] == [3, 4, 5, 6]
    path = tmp_path / "pedidos.parquet"
    path.write_bytes(transform.parquet_bytes(rows, transform.ORDER_FIELDS, {
        "id": "BIGINT", "cliente_id": "BIGINT", "data": "DATE", "valor": "DECIMAL(18,2)"
    }))
    with duckdb.connect() as connection:
        assert connection.execute("SELECT * FROM read_parquet(?) ORDER BY id", [str(path)]).fetchall() == [
            (1, 2, date(2026, 1, 31), Decimal("10.50")),
            (6, 2, date(2026, 1, 31), Decimal("9999999999999999.99")),
        ]


@pytest.mark.parametrize("data", [b"id,cliente_id,valor,data\n", b"\xff"])
def test_invalid_order_file(data):
    with pytest.raises(transform.InvalidData):
        transform.parse_orders_csv(data)


def test_invalid_upload_rejected(s3):
    client = TestClient(backend.app)
    assert client.post("/api/ingestions", files={"file": ("data.txt", b"test")}).status_code == 400
    assert client.post("/api/ingestions", files={"file": ("data.csv", b"")}).status_code == 400
    assert not s3.objects


def test_retry_dead_letter_sends_before_deleting(monkeypatch):
    class Queue:
        def __init__(self):
            self.actions = []

        def get_queue_url(self, QueueName):
            return {"QueueUrl": QueueName}

        def receive_message(self, **kwargs):
            return {"Messages": [{"Body": "event", "ReceiptHandle": "receipt",
                                  "MessageAttributes": {"kind": {"DataType": "String", "StringValue": "csv"}}}]}

        def send_message(self, **kwargs):
            self.actions.append(("send", kwargs))

        def delete_message(self, **kwargs):
            self.actions.append(("delete", kwargs))

    queue = Queue()
    monkeypatch.setattr(backend, "aws_client", lambda service: queue)
    response = TestClient(backend.app).post("/api/queues/dlq/retry")
    assert response.status_code == 202
    assert [action for action, _ in queue.actions] == ["send", "delete"]
    assert queue.actions[0][1]["MessageBody"] == "event"
    assert queue.actions[0][1]["MessageAttributes"]["kind"]["StringValue"] == "csv"
    assert queue.actions[1][1]["ReceiptHandle"] == "receipt"


def test_retry_dead_letter_keeps_message_if_send_fails(monkeypatch):
    class Queue:
        def get_queue_url(self, QueueName):
            return {"QueueUrl": QueueName}

        def receive_message(self, **kwargs):
            return {"Messages": [{"Body": "event", "ReceiptHandle": "receipt"}]}

        def send_message(self, **kwargs):
            raise ClientError({"Error": {"Code": "ServiceUnavailable", "Message": "unavailable"}}, "SendMessage")

        def delete_message(self, **kwargs):
            pytest.fail("A mensagem não deve ser excluída após falha no envio")

    monkeypatch.setattr(backend, "aws_client", lambda service: Queue())
    assert TestClient(backend.app).post("/api/queues/dlq/retry").status_code == 503


def test_retry_dead_letter_delete_failure_does_not_cancel_sent_event(s3, monkeypatch):
    client = TestClient(backend.app)
    run = client.post(
        "/api/ingestions", files={"file": ("clientes.csv", b"id,nome,cidade\n1,Ana,Rio\n")}
    ).json()
    store.mark_attempt(run["id"], 3, "failed")

    class Queue:
        def get_queue_url(self, QueueName):
            return {"QueueUrl": QueueName}

        def receive_message(self, **kwargs):
            return {"Messages": [{"Body": json.dumps({"Records": [event(run)]}), "ReceiptHandle": "receipt"}]}

        def send_message(self, **kwargs):
            return {}

        def delete_message(self, **kwargs):
            raise ClientError({"Error": {"Code": "ServiceUnavailable", "Message": "unavailable"}}, "DeleteMessage")

    monkeypatch.setattr(backend, "aws_client", lambda service: Queue())
    assert client.post("/api/queues/dlq/retry").status_code == 503
    assert client.get(f"/api/ingestions/{run['id']}").json()["status"] == "recebido"
    handler.process_record(s3, "lake-processed", event(run))
    result = client.get(f"/api/ingestions/{run['id']}").json()
    assert result["status"] == "concluido"
    assert result["failure_history"][0]["error"] == "failed"


def test_retry_dead_letter_when_empty(monkeypatch):
    class Queue:
        def get_queue_url(self, QueueName):
            return {"QueueUrl": QueueName}

        def receive_message(self, **kwargs):
            return {}

    monkeypatch.setattr(backend, "aws_client", lambda service: Queue())
    assert TestClient(backend.app).post("/api/queues/dlq/retry").status_code == 404


@pytest.mark.parametrize("size,expected", [(10 * 1024 * 1024, 202), (10 * 1024 * 1024 + 1, 400)])
def test_upload_size_limit(s3, size, expected):
    client = TestClient(backend.app)
    response = client.post("/api/ingestions", files={"file": ("clientes.csv", b"a" * size)})
    assert response.status_code == expected


def test_infrastructure_error_retries(s3, monkeypatch):
    client = TestClient(backend.app)
    status = client.post("/api/ingestions", files={"file": ("clientes.csv", b"id,nome,cidade\n1,Ana,Rio\n")}).json()

    def fail(_rows):
        raise RuntimeError("unavailable")

    monkeypatch.setattr(store, "parquet_bytes", lambda *args: fail(args[0]))
    monkeypatch.setattr(handler.boto3, "client", lambda *args, **kwargs: s3)
    monkeypatch.setenv("PROCESSED_BUCKET", "lake-processed")
    with pytest.raises(RuntimeError, match="unavailable"):
        handler.lambda_handler({
            "Records": [{"body": json.dumps({"Records": [event(status)]}),
                         "attributes": {"ApproximateReceiveCount": "1"}}]
        }, None)
    assert client.get(f"/api/ingestions/{status['id']}").json()["status"] == "tentando_novamente"


def test_invalid_sqs_payload_is_not_silently_accepted(monkeypatch):
    monkeypatch.setattr(handler.boto3, "client", lambda *args, **kwargs: FakeS3())
    monkeypatch.setenv("PROCESSED_BUCKET", "lake-processed")
    with pytest.raises(ValueError, match="S3 records"):
        handler.lambda_handler({"Records": [{"body": "{}"}]}, None)
    with pytest.raises(ValueError, match="S3 records"):
        handler.lambda_handler({"Records": [{"body": '{"Records":[]}'}]}, None)
    assert handler.lambda_handler({"Records": [{"body": '{"Event":"s3:TestEvent"}'}]}, None) == {
        "processed_events": 0
    }


def test_lambda_ignores_external_object_and_rejects_oversize(s3, monkeypatch):
    external = {"s3": {"bucket": {"name": "lake-raw"}, "object": {"key": "other/file.csv"}}}
    handler.process_record(s3, "lake-processed", external)
    assert ("lake-processed", "events/lake-raw/other/file.csv.json") in s3.objects
    assert handler.ingestion_id({"s3": {"object": {"key": "uploads/not-a-uuid/clientes.csv"}}}) is None
    with pytest.raises(ValueError, match="S3 event"):
        handler.ingestion_id({})
    run = TestClient(backend.app).post(
        "/api/ingestions", files={"file": ("clientes.csv", b"id,nome,cidade\n1,Ana,Rio\n")}
    ).json()
    monkeypatch.setattr(s3, "get_object", lambda **kwargs: {"ContentLength": handler.MAX_FILE_SIZE + 1})
    with pytest.raises(ValueError, match="10 MiB"):
        handler.process_record(s3, "lake-processed", event(run))


def test_lambda_post_sends_json_to_configured_backend(monkeypatch):
    captured = []
    monkeypatch.setenv("BACKEND_URL", "http://backend:8000/")

    def open_request(request, timeout):
        captured.append((request, timeout))
        return io.BytesIO(b'{"status":"ok"}')

    monkeypatch.setattr(handler, "urlopen", open_request)
    assert handler.post_backend("/internal/test", {"id": 3}, timeout=7) == {"status": "ok"}
    request, timeout = captured[0]
    assert request.full_url == "http://backend:8000/internal/test"
    assert request.get_method() == "POST"
    assert json.loads(request.data) == {"id": 3}
    assert timeout == 7


def test_lambda_processes_queue_event(s3, monkeypatch):
    client = TestClient(backend.app)
    run = client.post(
        "/api/ingestions", files={"file": ("clientes.csv", b"id,nome,cidade\n1,Ana,Rio\n")}
    ).json()
    monkeypatch.setattr(handler.boto3, "client", lambda *args, **kwargs: s3)
    monkeypatch.setenv("PROCESSED_BUCKET", "lake-processed")
    response = handler.lambda_handler({"Records": [{"body": json.dumps({"Records": [event(run)]})}]}, None)
    assert response == {"processed_events": 1}
    assert client.get(f"/api/ingestions/{run['id']}").json()["status"] == "concluido"


def test_lambda_preserves_original_failure_when_reporting_fails(s3, monkeypatch, caplog):
    run = TestClient(backend.app).post(
        "/api/ingestions", files={"file": ("clientes.csv", b"id,nome,cidade\n1,Ana,Rio\n")}
    ).json()
    monkeypatch.setattr(handler.boto3, "client", lambda *args, **kwargs: s3)
    monkeypatch.setenv("PROCESSED_BUCKET", "lake-processed")

    def fail_processing(*args):
        raise ValueError("erro original")

    def fail_reporting(*args, **kwargs):
        raise URLError("backend indisponível")

    monkeypatch.setattr(handler, "process_record", fail_processing)
    monkeypatch.setattr(handler, "post_backend", fail_reporting)
    with pytest.raises(ValueError, match="erro original"):
        handler.lambda_handler({"Records": [{"body": json.dumps({"Records": [event(run)]})}]}, None)
    assert "Não foi possível registrar a falha" in caplog.text


def test_lambda_package_contains_handler(tmp_path):
    package_spec = importlib.util.spec_from_file_location(
        "lake_packager", Path(__file__).parents[1] / "lambda" / "package.py"
    )
    packager = importlib.util.module_from_spec(package_spec)
    package_spec.loader.exec_module(packager)
    source = tmp_path / "source.py"
    source.write_text("def lambda_handler(event, context): return event\n", encoding="utf-8")
    destination = tmp_path / "lambda.zip"
    packager.create_package(source, destination)
    with ZipFile(destination) as archive:
        assert archive.namelist() == ["handler.py"]
        assert archive.read("handler.py") == source.read_bytes()
