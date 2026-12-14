import csv
import io
import re
import tempfile
from datetime import date
from decimal import Decimal
from pathlib import Path

import duckdb


FIELDS = ["id", "nome", "cidade"]
ORDER_FIELDS = ["id", "cliente_id", "data", "valor"]
ORDER_TYPES = {"id": "BIGINT", "cliente_id": "BIGINT", "data": "DATE", "valor": "DECIMAL(18,2)"}
CLIENT_TYPES = {"id": "BIGINT", "nome": "VARCHAR", "cidade": "VARCHAR"}
MAX_ID = 9223372036854775807


class InvalidData(ValueError):
    pass


def parse_csv(content, include_lines=False):
    try:
        reader = csv.DictReader(io.StringIO(content.decode("utf-8-sig"), newline=""), strict=True)
        if reader.fieldnames != FIELDS:
            raise InvalidData("O CSV deve ter as colunas id,nome,cidade nessa ordem.")
        valid = []
        invalid = []
        for row in reader:
            try:
                identifier = int(row["id"])
                if not 0 < identifier <= MAX_ID or not row["nome"] or not row["cidade"] or None in row:
                    raise ValueError
                values = (identifier, row["nome"].strip(), row["cidade"].strip())
                if not values[1] or not values[2]:
                    raise ValueError
                valid.append((reader.line_num, values) if include_lines else values)
            except (ValueError, TypeError):
                invalid.append({"line": reader.line_num, "reason": "id, nome ou cidade inválido"})
        return valid, invalid
    except (UnicodeDecodeError, csv.Error) as exc:
        raise InvalidData(f"CSV inválido: {exc}") from exc


def parse_orders_csv(content, include_lines=False):
    try:
        reader = csv.DictReader(io.StringIO(content.decode("utf-8-sig"), newline=""), strict=True)
        if reader.fieldnames != ORDER_FIELDS:
            raise InvalidData("O CSV deve ter as colunas id,cliente_id,data,valor nessa ordem.")
        valid = []
        invalid = []
        for row in reader:
            try:
                order_id, customer_id = int(row["id"]), int(row["cliente_id"])
                order_date = date.fromisoformat(row["data"])
                amount_text = row["valor"]
                if (
                    None in row
                    or not 0 < order_id <= MAX_ID
                    or not 0 < customer_id <= MAX_ID
                    or order_date.isoformat() != row["data"]
                    or not re.fullmatch(r"[0-9]{1,16}(?:\.[0-9]{1,2})?", amount_text)
                ):
                    raise ValueError
                amount = Decimal(amount_text)
                if not 0 < amount <= Decimal("9999999999999999.99"):
                    raise ValueError
                values = (order_id, customer_id, order_date.isoformat(), amount)
                valid.append((reader.line_num, values) if include_lines else values)
            except (ValueError, TypeError):
                invalid.append({"line": reader.line_num, "reason": "id, cliente_id, data ou valor inválido"})
        return valid, invalid
    except (UnicodeDecodeError, csv.Error) as exc:
        raise InvalidData(f"CSV inválido: {exc}") from exc


def parquet_bytes(rows, fields=None, dtype=None):
    fields = fields or FIELDS
    dtype = dtype or CLIENT_TYPES
    with tempfile.TemporaryDirectory() as directory:
        csv_path = Path(directory) / "data.csv"
        parquet_path = Path(directory) / "data.parquet"
        with csv_path.open("w", encoding="utf-8", newline="") as file:
            writer = csv.writer(file)
            writer.writerow(fields)
            writer.writerows(rows)
        with duckdb.connect() as connection:
            connection.read_csv(str(csv_path), header=True, dtype=dtype).write_parquet(str(parquet_path))
        return parquet_path.read_bytes()
