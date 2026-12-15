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
CONTRACT_VERSION = "1.0.0"
LEGACY_CONTRACT_VERSION = "1.0.0"
CONTRACTS = {
    "clientes": {
        "version": CONTRACT_VERSION,
        "columns": FIELDS,
        "rules": [
            "ID inteiro positivo de até 64 bits.",
            "Nome e cidade não vazios.",
            "Um cliente com ID existente atualiza seus dados.",
        ],
    },
    "pedidos": {
        "version": CONTRACT_VERSION,
        "columns": ORDER_FIELDS,
        "rules": [
            "IDs inteiros positivos de até 64 bits.",
            "Data válida no formato AAAA-MM-DD.",
            "Valor positivo com até duas casas decimais.",
            "Pedidos idênticos são ignorados; conflitos vão para quarentena.",
            "Pedidos sem cliente permanecem pendentes.",
        ],
    },
}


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


def parse_contract(dataset, version, content):
    parsers = {
        ("clientes", "1.0.0"): parse_csv,
        ("pedidos", "1.0.0"): parse_orders_csv,
    }
    parser = parsers.get((dataset, version))
    if parser is None:
        raise InvalidData(f"Contrato não suportado: {dataset} versão {version}.")
    return parser(content, include_lines=True)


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
