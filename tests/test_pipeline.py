import importlib.util
import io
import json
from pathlib import Path

import duckdb
import pytest
from fastapi.testclient import TestClient

from backend import app as backend


spec = importlib.util.spec_from_file_location("lake_handler", Path(__file__).parents[1] / "lambda" / "handler.py")
handler = importlib.util.module_from_spec(spec)
spec.loader.exec_module(handler)


class FakeS3:
    def __init__(self):
        self.objects = {}

    def put_object(self, Bucket, Key, Body, **kwargs):
        self.objects[Bucket, Key] = Body

    def get_object(self, Bucket, Key):
        body = self.objects[Bucket, Key]
        return {"Body": io.BytesIO(body), "ContentLength": len(body)}


@pytest.fixture
def s3(monkeypatch):
    client = FakeS3()
    monkeypatch.setattr(backend, "s3_client", lambda: client)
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
    assert client.get(f"/api/ingestions/{status['id']}/preview").json() == {
        "rows": [{"id": 1, "nome": "Ana", "cidade": "Recife"}]
    }
    assert json.loads(s3.objects["lake-processed", f"quarantine/{status['id']}.json"])[0]["line"] == 3
    handler.process_record(s3, "lake-processed", event(status))
    assert client.get(f"/api/ingestions/{status['id']}").json() == result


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
    rows, invalid = handler.parse_csv(b"id,nome,cidade\n1, ,Rio\n9223372036854775808,Ana,Rio\n2,Bia,Rio\n")
    assert rows == [(2, "Bia", "Rio")]
    assert [row["line"] for row in invalid] == [2, 3]


def test_empty_valid_dataset_creates_parquet(tmp_path):
    path = tmp_path / "empty.parquet"
    path.write_bytes(handler.parquet_bytes([]))
    with duckdb.connect() as connection:
        assert connection.execute("SELECT COUNT(*) FROM read_parquet(?)", [str(path)]).fetchone() == (0,)


def test_parquet_preserves_csv_text(tmp_path):
    content = 'id,nome,cidade\n1,"Ana, Maria","São Paulo"\n2,"Bia ""B""","Rio\nCentro"\n'.encode("utf-8")
    rows, invalid = handler.parse_csv(content)
    assert not invalid
    path = tmp_path / "clientes.parquet"
    path.write_bytes(handler.parquet_bytes(rows))
    with duckdb.connect() as connection:
        assert connection.execute("SELECT * FROM read_parquet(?) ORDER BY id", [str(path)]).fetchall() == [
            (1, "Ana, Maria", "São Paulo"),
            (2, 'Bia "B"', "Rio\nCentro"),
        ]


def test_invalid_upload_rejected(s3):
    client = TestClient(backend.app)
    assert client.post("/api/ingestions", files={"file": ("data.txt", b"test")}).status_code == 400
    assert client.post("/api/ingestions", files={"file": ("data.csv", b"")}).status_code == 400
    assert not s3.objects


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

    monkeypatch.setattr(handler, "parquet_bytes", fail)
    with pytest.raises(RuntimeError, match="unavailable"):
        handler.process_record(s3, "lake-processed", event(status))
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
