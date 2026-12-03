import os
from pathlib import Path

import psycopg


def principal() -> None:
    esquema = Path(__file__).resolve().parents[2] / "sql/init/001_schema.sql"
    with psycopg.connect(
        host=os.environ.get("POSTGRES_HOST", "127.0.0.1"),
        port=int(os.environ.get("POSTGRES_PORT", "5432")),
        dbname=os.environ["POSTGRES_DB"],
        user=os.environ["POSTGRES_USER"],
        password=os.environ["POSTGRES_PASSWORD"],
        connect_timeout=5,
    ) as conexao:
        conexao.execute(esquema.read_text(encoding="utf-8"))
    print("Esquema do pipeline conferido.")


if __name__ == "__main__":
    principal()
