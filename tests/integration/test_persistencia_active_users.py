from datetime import UTC, datetime

import pytest

from src.consumers.active_users.persistencia import gravar_lote


def criar_atividade(sessao="sessao_1", usuario="usuario_1", minuto=7):
    return {
        "session_id": sessao,
        "user_id": usuario,
        "ultima_atividade": datetime(2026, 12, 1, 12, minuto, tzinfo=UTC),
    }


def test_repeticao_e_evento_atrasado_preservam_ultima_atividade(conexao):
    evento = criar_atividade()
    gravar_lote(conexao, [evento, evento, criar_atividade(minuto=2)])
    gravar_lote(conexao, [evento])
    assert conexao.execute(
        "SELECT session_id, user_id, ultima_atividade FROM sessoes_ativas"
    ).fetchall() == [
        ("sessao_1", "usuario_1", datetime(2026, 12, 1, 12, 7, tzinfo=UTC))
    ]
    gravar_lote(conexao, [criar_atividade(minuto=9)])
    assert conexao.execute(
        "SELECT ultima_atividade FROM sessoes_ativas"
    ).fetchone() == (datetime(2026, 12, 1, 12, 9, tzinfo=UTC),)


def test_preserva_duas_sessoes_do_mesmo_usuario(conexao):
    gravar_lote(conexao, [criar_atividade(), criar_atividade(sessao="sessao_2")])
    assert conexao.execute(
        "SELECT count(*), count(DISTINCT user_id) FROM sessoes_ativas"
    ).fetchone() == (2, 1)


def test_conflito_de_usuario_desfaz_lote_inteiro(conexao):
    gravar_lote(conexao, [criar_atividade()])
    with pytest.raises(ValueError, match="usuario"):
        gravar_lote(
            conexao,
            [
                criar_atividade(sessao="sessao_0"),
                criar_atividade(usuario="outro_usuario", minuto=9),
            ],
        )
    assert conexao.execute(
        "SELECT session_id, user_id, ultima_atividade FROM sessoes_ativas"
    ).fetchall() == [
        ("sessao_1", "usuario_1", datetime(2026, 12, 1, 12, 7, tzinfo=UTC))
    ]


def test_conflito_dentro_do_mesmo_lote_nao_cria_sessao(conexao):
    with pytest.raises(ValueError, match="usuario"):
        gravar_lote(
            conexao, [criar_atividade(), criar_atividade(usuario="outro_usuario")]
        )
    assert conexao.execute("SELECT count(*) FROM sessoes_ativas").fetchone() == (0,)


def test_lote_vazio_nao_grava_sessoes(conexao):
    assert gravar_lote(conexao, []) == 0
    assert conexao.execute("SELECT count(*) FROM sessoes_ativas").fetchone() == (0,)


def test_recusa_conexao_sem_autocommit(conexao):
    conexao.autocommit = False
    try:
        with pytest.raises(ValueError, match="autocommit=True"):
            gravar_lote(conexao, [criar_atividade()])
    finally:
        conexao.autocommit = True


def test_recusa_transacao_externa(conexao):
    with conexao.transaction(), pytest.raises(ValueError, match="transacao"):
        gravar_lote(conexao, [criar_atividade()])
