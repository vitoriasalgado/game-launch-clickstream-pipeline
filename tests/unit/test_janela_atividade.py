from datetime import UTC, datetime

from src.consumers.active_users.atividade import calcular_inicio_atividade


def test_janela_padrao_preserva_segundos_e_fuso():
    instante = datetime(2026, 12, 1, 12, 10, 30, tzinfo=UTC)
    inicio = calcular_inicio_atividade(instante)
    assert inicio == datetime(2026, 12, 1, 12, 5, 30, tzinfo=UTC)
    assert inicio.tzinfo is UTC


def test_janela_configuravel_cruza_meia_noite():
    instante = datetime(2026, 12, 1, 0, 2, tzinfo=UTC)
    assert calcular_inicio_atividade(instante, 3) == datetime(
        2026, 11, 30, 23, 59, tzinfo=UTC
    )
