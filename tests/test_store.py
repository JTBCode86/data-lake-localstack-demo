from concurrent.futures import ThreadPoolExecutor
from decimal import Decimal
import sqlite3

import duckdb
import pytest

from backend import backup, store


@pytest.fixture
def database(tmp_path, monkeypatch):
    monkeypatch.setenv("DATA_LAKE_DB", str(tmp_path / "lake.sqlite"))
    store.initialize()
    return tmp_path


def create(run_id, dataset, raw):
    store.create({
        "id": run_id,
        "dataset": dataset,
        "filename": f"{dataset}.csv",
        "created_at": "2026-01-01T00:00:00Z",
        "status": "recebido",
        "source_key": f"uploads/{run_id}/{dataset}.csv",
        "size": len(raw),
    }, raw)


def curated_rows(tmp_path):
    path = tmp_path / "curated.parquet"
    path.write_bytes(store.curated())
    with duckdb.connect() as db:
        return db.execute("SELECT pedido_id, nome, cidade, valor FROM read_parquet(?) ORDER BY pedido_id",
                          [str(path)]).fetchall()


def test_pending_orders_become_curated_when_customer_arrives(database):
    create("orders", "pedidos", b"id,cliente_id,data,valor\n1,42,2026-01-02,12.34\n")
    assert store.process("orders")["status"] == "espelhando"
    assert store.mark_mirrored("orders")["status"] == "concluido"
    assert store.pending_count() == 1
    assert curated_rows(database) == []

    create("customers", "clientes", b"id,nome,cidade\n42,Ana,Recife\n")
    store.process("customers")
    store.mark_mirrored("customers")
    assert store.pending_count() == 0
    assert curated_rows(database) == [(1, "Ana", "Recife", Decimal("12.34"))]

    store.initialize()
    assert store.get("orders")["details"]["status"] == "concluido"
    assert curated_rows(database) == [(1, "Ana", "Recife", Decimal("12.34"))]


def test_duplicate_and_conflicting_orders_are_distinguished(database):
    create("orders", "pedidos", (
        b"id,cliente_id,data,valor\n"
        b"7,1,2026-01-01,10.00\n"
        b"7,1,2026-01-01,10.0\n"
        b"7,1,2026-01-01,11.00\n"
    ))
    result = store.process("orders")
    assert (result["valid_rows"], result["duplicate_rows"], result["invalid_rows"]) == (1, 1, 1)
    assert result["errors"] == [{"line": 4, "reason": "id de pedido existente com dados diferentes"}]
    assert store.mark_mirrored("orders")["status"] == "concluido_com_erros"
    assert store.pending_count() == 1


def test_concurrent_deliveries_and_interrupted_mirroring_are_idempotent(database):
    content = b"id,cliente_id,data,valor\n1,1,2026-01-01,10.00\n"
    create("first", "pedidos", content)
    create("second", "pedidos", content)
    with ThreadPoolExecutor(max_workers=2) as executor:
        results = list(executor.map(store.process, ["first", "second"]))
    assert sorted(result["valid_rows"] for result in results) == [0, 1]
    assert sorted(result["duplicate_rows"] for result in results) == [0, 1]
    store.interrupt_open()
    assert store.get("first")["details"]["status"] == "interrompido"
    store.prepare_retry("first")
    again = store.process("first")
    assert (again["valid_rows"], again["duplicate_rows"]) == (
        results[0]["valid_rows"], results[0]["duplicate_rows"]
    )
    store.mark_mirrored("first")
    assert store.pending_count() == 1


def test_failed_attempts_and_manual_retry_survive_reopening(database):
    create("orders", "pedidos", b"id,cliente_id,data,valor\n1,9,2026-01-01,10\n")
    store.mark_attempt("orders", 1, "primeira falha")
    store.mark_attempt("orders", 3, "serviço indisponível")
    store.initialize()
    assert store.get("orders")["details"]["status"] == "na_dlq"
    assert store.get("orders")["details"]["error"] == "serviço indisponível"
    assert store.process("orders")["status"] == "na_dlq"
    assert store.prepare_retry("orders")["status"] == "recebido"
    assert store.process("orders")["valid_rows"] == 1
    assert [(item["attempt"], item["error"]) for item in store.failures("orders")] == [
        (1, "primeira falha"), (3, "serviço indisponível")
    ]


def test_invalid_header_does_not_change_data(database):
    create("invalid", "pedidos", b"id,wrong\n1,2\n")
    assert store.process("invalid")["status"] == "falhou"
    assert store.curated() is None
    assert store.pending_count() == 0


def test_legacy_and_unsupported_contract_versions(database):
    create("legacy", "clientes", b"id,nome,cidade\n1,Ana,Rio\n")
    assert store.process("legacy")["valid_rows"] == 1
    details = {
        "id": "future", "dataset": "clientes", "contract_version": "9.0.0",
        "status": "recebido",
    }
    store.create(details, b"id,nome,cidade\n2,Bia,Rio\n")
    result = store.process("future")
    assert result["status"] == "falhou"
    assert "Contrato não suportado" in result["error"]
    assert result["duration_ms"] >= 0
    assert store.customer_count() == 1


def test_backup_restore_preserves_snapshot_and_invalidates_s3_mirror(database):
    create("first", "clientes", b"id,nome,cidade\n1,Ana,Rio\n")
    store.process("first")
    store.mark_mirrored("first")
    snapshot = database / "backup.sqlite"
    backup.backup(snapshot)
    original_generation = store.generation()
    create("second", "clientes", b"id,nome,cidade\n2,Bia,Rio\n")
    store.process("second")
    store.mark_mirrored("second")
    assert store.customer_count() == 2

    backup.restore(snapshot, backend_stopped=True)
    assert store.customer_count() == 1
    assert store.get("first")["status"] == "concluido"
    assert store.get("second") is None
    assert store.generation() != original_generation


def test_backup_and_restore_reject_unsafe_inputs(database):
    snapshot = database / "backup.sqlite"
    backup.backup(snapshot)
    original = snapshot.read_bytes()
    with pytest.raises(FileExistsError):
        backup.backup(snapshot)
    assert snapshot.read_bytes() == original
    with pytest.raises(ValueError, match="Pare o backend"):
        backup.restore(snapshot, backend_stopped=False)
    with pytest.raises(ValueError, match="diferente"):
        backup.restore(store.database_path(), backend_stopped=True)
    sidecar = database / "lake.sqlite-wal"
    sidecar.touch()
    with pytest.raises(ValueError, match="auxiliares"):
        backup.restore(snapshot, backend_stopped=True)
    sidecar.unlink()

    invalid = database / "invalid.sqlite"
    with sqlite3.connect(invalid) as connection:
        connection.execute("CREATE TABLE unrelated (id INTEGER)")
    generation = store.generation()
    with pytest.raises(ValueError, match="backup válido"):
        backup.restore(invalid, backend_stopped=True)
    assert store.generation() == generation
    assert not list(database.glob(".restore-*"))


def test_backup_cli_and_missing_source(database, monkeypatch, capsys):
    snapshot = database / "backup.sqlite"
    monkeypatch.setattr("sys.argv", ["backup", "backup", str(snapshot)])
    backup.main()
    assert "backup:" in capsys.readouterr().out
    monkeypatch.setattr("sys.argv", ["backup", "restore", str(snapshot), "--backend-stopped"])
    backup.main()
    assert "restore:" in capsys.readouterr().out
    monkeypatch.setenv("DATA_LAKE_DB", str(database / "missing.sqlite"))
    missing_copy = database / "missing-copy.sqlite"
    with pytest.raises(sqlite3.OperationalError):
        backup.backup(missing_copy)
    assert not missing_copy.exists()


def test_restore_accepts_backup_from_before_event_tracking(database):
    create("legacy", "clientes", b"id,nome,cidade\n1,Ana,Rio\n")
    store.process("legacy")
    store.mark_mirrored("legacy")
    snapshot = database / "legacy.sqlite"
    backup.backup(snapshot)
    with sqlite3.connect(snapshot) as connection:
        connection.execute("DROP TABLE ingestion_events")
    backup.restore(snapshot, backend_stopped=True)
    store.initialize()
    assert store.get("legacy")["status"] == "concluido"
    assert store.events("legacy") == []
