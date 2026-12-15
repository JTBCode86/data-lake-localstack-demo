import json
import os
import sqlite3
from contextlib import contextmanager
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path
from uuid import uuid4

from pipeline.transform import (
    CLIENT_TYPES,
    LEGACY_CONTRACT_VERSION,
    FIELDS,
    ORDER_FIELDS,
    ORDER_TYPES,
    InvalidData,
    parquet_bytes,
    parse_contract,
)


CURATED_FIELDS = ["pedido_id", "cliente_id", "nome", "cidade", "data", "valor"]
CURATED_TYPES = {
    "pedido_id": "BIGINT",
    "cliente_id": "BIGINT",
    "nome": "VARCHAR",
    "cidade": "VARCHAR",
    "data": "DATE",
    "valor": "DECIMAL(18,2)",
}
TERMINAL = {"concluido", "concluido_com_erros", "falhou"}
RECOVERABLE = {"interrompido", "na_dlq"}


@contextmanager
def connect():
    path = database_path()
    path.parent.mkdir(parents=True, exist_ok=True)
    connection = sqlite3.connect(path, timeout=30)
    connection.row_factory = sqlite3.Row
    try:
        with connection:
            yield connection
    finally:
        connection.close()


def database_path():
    return Path(os.environ.get("DATA_LAKE_DB") or Path("data") / "data-lake.sqlite")


def initialize():
    with connect() as db:
        db.executescript(
            """
            CREATE TABLE IF NOT EXISTS metadata (key TEXT PRIMARY KEY, value TEXT NOT NULL);
            CREATE TABLE IF NOT EXISTS ingestions (
                id TEXT PRIMARY KEY,
                status TEXT NOT NULL,
                details TEXT NOT NULL,
                raw BLOB NOT NULL,
                output BLOB,
                quarantine TEXT,
                result_status TEXT
            );
            CREATE TABLE IF NOT EXISTS customers (
                id INTEGER PRIMARY KEY,
                name TEXT NOT NULL,
                city TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS orders (
                id INTEGER PRIMARY KEY,
                customer_id INTEGER NOT NULL,
                order_date TEXT NOT NULL,
                amount_cents INTEGER NOT NULL
            );
            CREATE TABLE IF NOT EXISTS artifacts (key TEXT PRIMARY KEY, content BLOB NOT NULL);
            CREATE TABLE IF NOT EXISTS failures (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                ingestion_id TEXT NOT NULL,
                recorded_at TEXT NOT NULL,
                attempt INTEGER NOT NULL,
                error TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS ingestion_events (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                ingestion_id TEXT NOT NULL,
                recorded_at TEXT NOT NULL,
                status TEXT NOT NULL
            );
            """
        )
        db.execute(
            "INSERT OR IGNORE INTO metadata(key, value) VALUES ('generation', ?)",
            (str(uuid4()),),
        )


def generation():
    with connect() as db:
        return db.execute("SELECT value FROM metadata WHERE key = 'generation'").fetchone()[0]


def _write_details(db, details):
    previous = db.execute("SELECT status FROM ingestions WHERE id = ?", (details["id"],)).fetchone()
    if previous is not None and previous["status"] != details["status"]:
        _record_event(db, details["id"], details["status"])
    db.execute(
        "UPDATE ingestions SET status = ?, details = ? WHERE id = ?",
        (details["status"], json.dumps(details, ensure_ascii=False), details["id"]),
    )


def _record_event(db, run_id, status):
    db.execute(
        "INSERT INTO ingestion_events(ingestion_id, recorded_at, status) VALUES (?, ?, ?)",
        (str(run_id), datetime.now(timezone.utc).isoformat(), status),
    )


def _record_failure(db, run_id, attempt, error):
    db.execute(
        "INSERT INTO failures(ingestion_id, recorded_at, attempt, error) VALUES (?, ?, ?, ?)",
        (str(run_id), datetime.now(timezone.utc).isoformat(), attempt, error[:500]),
    )


def create(details, raw):
    with connect() as db:
        db.execute(
            "INSERT INTO ingestions(id, status, details, raw) VALUES (?, ?, ?, ?)",
            (details["id"], details["status"], json.dumps(details, ensure_ascii=False), raw),
        )
        _record_event(db, details["id"], details["status"])


def get(run_id):
    with connect() as db:
        row = db.execute("SELECT * FROM ingestions WHERE id = ?", (str(run_id),)).fetchone()
    if row is None:
        return None
    result = dict(row)
    result["details"] = json.loads(row["details"])
    return result


def all_run_ids():
    with connect() as db:
        rows = db.execute("SELECT id FROM ingestions ORDER BY rowid").fetchall()
    return [row["id"] for row in rows]


def list_details():
    with connect() as db:
        rows = db.execute("SELECT details FROM ingestions ORDER BY rowid DESC").fetchall()
    return [json.loads(row["details"]) for row in rows]


def interrupt_open():
    with connect() as db:
        db.execute("BEGIN IMMEDIATE")
        rows = db.execute(
            "SELECT details FROM ingestions WHERE status IN ('recebido', 'processando', 'tentando_novamente', 'espelhando')"
        ).fetchall()
        for row in rows:
            details = json.loads(row["details"])
            details["status"] = "interrompido"
            details["error"] = "Processamento interrompido; reenvie manualmente."
            _record_failure(db, details["id"], 0, details["error"])
            _write_details(db, details)
        if rows:
            db.execute("UPDATE metadata SET value = ? WHERE key = 'generation'", (str(uuid4()),))


def mark_attempt(run_id, attempt, error):
    with connect() as db:
        db.execute("BEGIN IMMEDIATE")
        row = db.execute("SELECT status, details FROM ingestions WHERE id = ?", (str(run_id),)).fetchone()
        if row is None or row["status"] in TERMINAL | RECOVERABLE:
            return
        details = json.loads(row["details"])
        details.update(
            status="na_dlq" if attempt >= 3 else "tentando_novamente",
            attempts=attempt,
            error=error[:500],
            last_attempt_at=datetime.now(timezone.utc).isoformat(),
        )
        _record_failure(db, run_id, attempt, error)
        _write_details(db, details)


def prepare_retry(run_id):
    with connect() as db:
        db.execute("BEGIN IMMEDIATE")
        row = db.execute("SELECT status, details FROM ingestions WHERE id = ?", (str(run_id),)).fetchone()
        if row is None:
            return None
        if row["status"] not in RECOVERABLE:
            raise ValueError("A ingestão não está disponível para reprocessamento.")
        details = json.loads(row["details"])
        details["status"] = "recebido"
        details.pop("error", None)
        _write_details(db, details)
        return details


def retry_failed(run_id, error):
    with connect() as db:
        db.execute("BEGIN IMMEDIATE")
        row = db.execute("SELECT status, details FROM ingestions WHERE id = ?", (str(run_id),)).fetchone()
        if row is None or row["status"] != "recebido":
            return
        details = json.loads(row["details"])
        details.update(status="interrompido", error=error[:500])
        _record_failure(db, run_id, 0, error)
        _write_details(db, details)


def _curated(db):
    rows = db.execute(
        """
        SELECT o.id, o.customer_id, c.name, c.city, o.order_date, o.amount_cents
        FROM orders o JOIN customers c ON c.id = o.customer_id ORDER BY o.id
        """
    ).fetchall()
    values = [
        (row["id"], row["customer_id"], row["name"], row["city"], row["order_date"],
         Decimal(row["amount_cents"]) / 100)
        for row in rows
    ]
    return parquet_bytes(values, CURATED_FIELDS, CURATED_TYPES)


def process(run_id):
    with connect() as db:
        db.execute("BEGIN IMMEDIATE")
        row = db.execute("SELECT * FROM ingestions WHERE id = ?", (str(run_id),)).fetchone()
        if row is None:
            raise LookupError("Ingestão não encontrada.")
        details = json.loads(row["details"])
        if row["status"] in TERMINAL | RECOVERABLE:
            return details
        if row["result_status"] is not None:
            details["status"] = "espelhando"
            _write_details(db, details)
            return details
        try:
            is_order = details["dataset"] == "pedidos"
            details["status"] = "processando"
            details.setdefault("started_at", datetime.now(timezone.utc).isoformat())
            _write_details(db, details)
            valid, invalid = parse_contract(
                details["dataset"], details.get("contract_version", LEGACY_CONTRACT_VERSION), row["raw"]
            )
            accepted = []
            duplicates = 0
            for line, values in valid:
                if not is_order:
                    db.execute(
                        """INSERT INTO customers(id, name, city) VALUES (?, ?, ?)
                           ON CONFLICT(id) DO UPDATE SET name = excluded.name, city = excluded.city""",
                        values,
                    )
                    accepted.append(values)
                    continue
                order_id, customer_id, order_date, amount = values
                cents = int(amount * 100)
                previous = db.execute(
                    "SELECT customer_id, order_date, amount_cents FROM orders WHERE id = ?", (order_id,)
                ).fetchone()
                if previous is not None:
                    if tuple(previous) == (customer_id, order_date, cents):
                        duplicates += 1
                    else:
                        invalid.append({"line": line, "reason": "id de pedido existente com dados diferentes"})
                    continue
                db.execute(
                    "INSERT INTO orders(id, customer_id, order_date, amount_cents) VALUES (?, ?, ?, ?)",
                    (order_id, customer_id, order_date, cents),
                )
                accepted.append(values)
            invalid.sort(key=lambda item: item["line"])
            output = parquet_bytes(
                accepted,
                ORDER_FIELDS if is_order else FIELDS,
                ORDER_TYPES if is_order else CLIENT_TYPES,
            )
            curated = _curated(db)
            db.execute(
                "INSERT INTO artifacts(key, content) VALUES ('curated/pedidos.parquet', ?) "
                "ON CONFLICT(key) DO UPDATE SET content = excluded.content",
                (curated,),
            )
            result_status = "concluido_com_erros" if invalid else "concluido"
            details.update(
                status="espelhando",
                valid_rows=len(accepted),
                invalid_rows=len(invalid),
                duplicate_rows=duplicates,
                output_key=f"processed/{details['dataset']}/{run_id}.parquet",
                errors=invalid[:20],
            )
            details.pop("error", None)
            db.execute(
                "UPDATE ingestions SET output = ?, quarantine = ?, result_status = ? WHERE id = ?",
                (output, json.dumps(invalid, ensure_ascii=False) if invalid else None, result_status, str(run_id)),
            )
        except InvalidData as exc:
            details.update(status="falhou", error=str(exc))
            _finish(details)
            _record_failure(db, run_id, 0, str(exc))
        _write_details(db, details)
        return details


def mark_mirrored(run_id):
    with connect() as db:
        db.execute("BEGIN IMMEDIATE")
        row = db.execute("SELECT status, details, result_status FROM ingestions WHERE id = ?", (str(run_id),)).fetchone()
        if row is None:
            raise LookupError("Ingestão não encontrada.")
        details = json.loads(row["details"])
        if row["status"] == "espelhando":
            details["status"] = row["result_status"]
            _finish(details)
            _write_details(db, details)
        return details


def curated():
    with connect() as db:
        row = db.execute("SELECT content FROM artifacts WHERE key = 'curated/pedidos.parquet'").fetchone()
    return None if row is None else row["content"]


def pending_count():
    with connect() as db:
        return db.execute(
            "SELECT COUNT(*) FROM orders o LEFT JOIN customers c ON c.id = o.customer_id WHERE c.id IS NULL"
        ).fetchone()[0]


def customer_count():
    with connect() as db:
        return db.execute("SELECT COUNT(*) FROM customers").fetchone()[0]


def failures(run_id):
    with connect() as db:
        rows = db.execute(
            "SELECT recorded_at, attempt, error FROM failures WHERE ingestion_id = ? ORDER BY id",
            (str(run_id),),
        ).fetchall()
    return [dict(row) for row in rows]


def events(run_id):
    with connect() as db:
        rows = db.execute(
            "SELECT recorded_at, status FROM ingestion_events WHERE ingestion_id = ? ORDER BY id",
            (str(run_id),),
        ).fetchall()
    return [dict(row) for row in rows]


def _finish(details):
    ended = datetime.now(timezone.utc)
    details["completed_at"] = ended.isoformat()
    if details.get("started_at"):
        start = datetime.fromisoformat(details["started_at"])
        details["duration_ms"] = max(0, round((ended - start).total_seconds() * 1000))
