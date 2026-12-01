from datetime import UTC, datetime
from uuid import uuid4

import psycopg
import pytest

from src.consumers.campaign_metrics.persistencia import gravar_lote


def criar_evento_preparado(**campos):
    evento = {
        "event_id": str(uuid4()),
        "inicio_janela": datetime(2026, 11, 19, 12, 3, tzinfo=UTC),
        "campaign_id": "campanha_sintetica_01",
        "page": "game-detail",
        "event_type": "trailer_play",
    }
    evento.update(campos)
    return evento


def test_repeticao_nao_incrementa_agregado(conexao):
    evento = criar_evento_preparado()

    assert gravar_lote(conexao, [evento, evento]) == 1
    assert gravar_lote(conexao, [evento]) == 0
    assert conexao.execute("SELECT quantidade FROM metricas_campanha").fetchall() == [
        (1,)
    ]
    assert conexao.execute(
        "SELECT count(*) FROM eventos_contabilizados_campanha"
    ).fetchone() == (1,)


def test_agrega_eventos_novos_e_separa_dimensoes(conexao):
    eventos = [
        criar_evento_preparado(),
        criar_evento_preparado(),
        criar_evento_preparado(campaign_id="campanha_sintetica_02"),
        criar_evento_preparado(page="pagina_nao_informada"),
        criar_evento_preparado(event_type="game_page_view"),
        criar_evento_preparado(inicio_janela=datetime(2026, 11, 19, 12, 4, tzinfo=UTC)),
    ]

    assert gravar_lote(conexao, eventos) == 6
    assert conexao.execute(
        "SELECT count(*), sum(quantidade) FROM metricas_campanha"
    ).fetchone() == (5, 6)
    assert conexao.execute(
        "SELECT max(quantidade) FROM metricas_campanha"
    ).fetchone() == (2,)


def test_falha_no_agregado_desfaz_registro_do_identificador(conexao):
    evento = criar_evento_preparado(inicio_janela=None)

    with pytest.raises(psycopg.errors.NotNullViolation):
        gravar_lote(conexao, [evento])

    assert conexao.execute(
        "SELECT count(*) FROM eventos_contabilizados_campanha"
    ).fetchone() == (0,)
    assert conexao.execute("SELECT count(*) FROM metricas_campanha").fetchone() == (0,)
    evento["inicio_janela"] = datetime(2026, 11, 19, 12, 3, tzinfo=UTC)
    assert gravar_lote(conexao, [evento]) == 1


def test_releitura_apos_commit_sql_nao_duplica(conexao):
    eventos = [criar_evento_preparado(), criar_evento_preparado()]

    assert gravar_lote(conexao, eventos) == 2
    # Simula releitura porque o offset Kafka nao foi confirmado apos o commit SQL.
    assert gravar_lote(conexao, eventos) == 0
    assert conexao.execute("SELECT quantidade FROM metricas_campanha").fetchall() == [
        (2,)
    ]


def test_lote_vazio_nao_grava(conexao):
    assert gravar_lote(conexao, []) == 0
    assert conexao.execute(
        "SELECT count(*) FROM eventos_contabilizados_campanha"
    ).fetchone() == (0,)
    assert conexao.execute("SELECT count(*) FROM metricas_campanha").fetchone() == (0,)


def test_recusa_conexao_sem_autocommit(conexao):
    conexao.autocommit = False
    try:
        with pytest.raises(ValueError, match="autocommit=True"):
            gravar_lote(conexao, [criar_evento_preparado()])
    finally:
        conexao.autocommit = True


def test_recusa_transacao_externa_ainda_nao_confirmada(conexao):
    with conexao.transaction(), pytest.raises(ValueError, match="transacao"):
        gravar_lote(conexao, [criar_evento_preparado()])
