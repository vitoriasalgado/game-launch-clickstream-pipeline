import os
from pathlib import Path
from uuid import uuid4

import psycopg
import pytest
from psycopg import sql


@pytest.fixture
def conexao():
    endereco = os.environ.get("TEST_POSTGRES_DSN")
    if not endereco:
        pytest.skip("Defina TEST_POSTGRES_DSN para um PostgreSQL de testes")
    with psycopg.connect(endereco, autocommit=True) as banco:
        esquema = "teste_campaign_" + uuid4().hex
        banco.execute(sql.SQL("CREATE SCHEMA {}").format(sql.Identifier(esquema)))
        try:
            banco.execute(
                sql.SQL("SET search_path TO {}").format(sql.Identifier(esquema))
            )
            banco.execute(Path("sql/init/001_schema.sql").read_text())
            yield banco
        finally:
            banco.execute(
                sql.SQL("DROP SCHEMA {} CASCADE").format(sql.Identifier(esquema))
            )
