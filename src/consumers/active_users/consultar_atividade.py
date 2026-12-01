import argparse
import os
from datetime import UTC, datetime
from pathlib import Path

import psycopg

from src.consumers.active_users.atividade import calcular_inicio_atividade


def consultar_atividade(
    conexao: psycopg.Connection, instante: datetime, janela_minutos: int = 5
) -> tuple[int, int]:
    if janela_minutos <= 0:
        raise ValueError("A janela deve ser positiva")
    inicio = calcular_inicio_atividade(instante, janela_minutos)
    consulta = Path("sql/consultar_atividade.sql").read_text(encoding="utf-8")
    return conexao.execute(
        consulta, {"inicio": inicio, "instante": instante}
    ).fetchone()


def principal() -> None:
    parser = argparse.ArgumentParser(description="Contar sessoes e usuarios ativos")
    parser.add_argument("--janela-minutos", type=int, default=5)
    argumentos = parser.parse_args()
    if argumentos.janela_minutos <= 0:
        parser.error("--janela-minutos deve ser positivo")
    with psycopg.connect(
        host=os.environ.get("POSTGRES_HOST", "127.0.0.1"),
        port=int(os.environ.get("POSTGRES_PORT", "5432")),
        dbname=os.environ["POSTGRES_DB"],
        user=os.environ["POSTGRES_USER"],
        password=os.environ["POSTGRES_PASSWORD"],
        connect_timeout=5,
    ) as conexao:
        sessoes, usuarios = consultar_atividade(
            conexao, datetime.now(UTC), argumentos.janela_minutos
        )
    print(f"Sessoes ativas: {sessoes} | Usuarios ativos: {usuarios}")


if __name__ == "__main__":
    principal()
