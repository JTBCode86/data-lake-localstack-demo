import argparse
import os
import sqlite3
import tempfile
from contextlib import closing
from pathlib import Path
from uuid import uuid4

from backend.store import database_path


def _validate(db):
    if db.execute("PRAGMA integrity_check").fetchone()[0] != "ok":
        raise ValueError("O arquivo SQLite não passou na verificação de integridade.")
    tables = {row[0] for row in db.execute("SELECT name FROM sqlite_master WHERE type = 'table'")}
    if not {"metadata", "ingestions", "customers", "orders", "artifacts", "failures"} <= tables:
        raise ValueError("O arquivo não é um backup válido do Data Lake Lab.")
    if db.execute("SELECT value FROM metadata WHERE key = 'generation'").fetchone() is None:
        raise ValueError("O backup não contém a geração do estado.")


def _open_source(path):
    return sqlite3.connect(path.resolve().as_uri() + "?mode=ro", uri=True)


def backup(destination):
    destination = Path(destination).resolve()
    source = database_path().resolve()
    with destination.open("xb"):
        pass
    complete = False
    try:
        with closing(_open_source(source)) as source_db, closing(sqlite3.connect(destination)) as target_db:
            _validate(source_db)
            source_db.backup(target_db)
            _validate(target_db)
        complete = True
    finally:
        if not complete:
            destination.unlink()


def restore(source, *, backend_stopped):
    if not backend_stopped:
        raise ValueError("Pare o backend e confirme com --backend-stopped antes de restaurar.")
    source = Path(source).resolve()
    destination = database_path().resolve()
    if source == destination:
        raise ValueError("O backup deve ser diferente do banco de destino.")
    for suffix in ("-wal", "-shm", "-journal"):
        if Path(str(destination) + suffix).exists():
            raise ValueError("Há arquivos SQLite auxiliares; recupere o banco antes de restaurar.")
    destination.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.NamedTemporaryFile(dir=destination.parent, prefix=".restore-", delete=False) as file:
        temporary = Path(file.name)
    try:
        with closing(_open_source(source)) as source_db, closing(sqlite3.connect(temporary)) as target_db:
            _validate(source_db)
            source_db.backup(target_db)
            _validate(target_db)
            with target_db:
                target_db.execute("UPDATE metadata SET value = ? WHERE key = 'generation'", (str(uuid4()),))
        os.replace(temporary, destination)
    finally:
        temporary.unlink(missing_ok=True)


def main():
    parser = argparse.ArgumentParser(description="Backup e restauração manuais do Data Lake Lab.")
    parser.add_argument("action", choices=("backup", "restore"))
    parser.add_argument("file", type=Path)
    parser.add_argument("--backend-stopped", action="store_true")
    args = parser.parse_args()
    if args.action == "backup":
        backup(args.file)
    else:
        restore(args.file, backend_stopped=args.backend_stopped)
    print(f"{args.action}: {args.file}")


if __name__ == "__main__":
    main()
