from datetime import UTC, datetime

from src.common.metricas_consumo import JanelaConsumo, calcular_taxa, medir_latencias_ms


def test_mede_idade_na_leitura_e_tempo_ate_gravacao():
    ocorrido = datetime(2026, 12, 1, 12, 0, 0, 250000, tzinfo=UTC)
    leitura = datetime(2026, 12, 1, 12, 0, 4, 250000, tzinfo=UTC)
    assert medir_latencias_ms(ocorrido, leitura, 10.0, 11.25) == (4000, 5250)


def test_ignora_latencia_quando_evento_esta_no_futuro():
    ocorrido = datetime(2026, 12, 1, 12, 0, 1, tzinfo=UTC)
    leitura = datetime(2026, 12, 1, 12, 0, 0, tzinfo=UTC)
    assert medir_latencias_ms(ocorrido, leitura, 10.0, 12.0) is None


def test_resumo_agrupa_amostras_e_reinicia_intervalo():
    janela = JanelaConsumo(10.0)
    janela.registrar([(1000.0, 2000.0), None])
    assert janela.resumir(14.9) is None
    janela.registrar([(3000.0, 5000.0)])
    assert janela.resumir(15.25) == {
        "etapas_ms": {},
        "mensagens_dlq": 0,
        "duracao_s": 5.25,
        "mensagens_confirmadas": 3,
        "mensagens_por_s": 0.5714285714285714,
        "amostras_latencia": 2,
        "horarios_futuros": 1,
        "idade_leitura_media_ms": 2000.0,
        "idade_leitura_max_ms": 3000.0,
        "ate_gravacao_media_ms": 3500.0,
        "ate_gravacao_max_ms": 5000.0,
    }
    assert janela.resumir(20.25) == {
        "etapas_ms": {},
        "mensagens_dlq": 0,
        "duracao_s": 5.0,
        "mensagens_confirmadas": 0,
        "mensagens_por_s": 0.0,
        "amostras_latencia": 0,
        "horarios_futuros": 0,
        "idade_leitura_media_ms": None,
        "idade_leitura_max_ms": None,
        "ate_gravacao_media_ms": None,
        "ate_gravacao_max_ms": None,
    }


def test_taxa_em_mensagens_por_segundo():
    assert calcular_taxa(600, 5.0) == 120.0
    assert calcular_taxa(3, 2.0) == 1.5
    assert calcular_taxa(0, 5.0) == 0.0


def test_resumo_etapas_mede_percentis_e_reinicia_rejeicoes():
    janela = JanelaConsumo(10.0)
    for duracao in range(1, 21):
        janela.registrar_etapa("gravacao_sql", duracao / 1000)
    janela.registrar_rejeicao()
    resumo = janela.resumir(15.0)
    escala = resumo["etapas_ms"]["gravacao_sql"]
    assert escala["amostras"] == 20
    assert escala["p50"] == 10.0
    assert escala["p95"] == 19.0
    assert escala["max"] == 20.0
    assert escala["total"] == 210.0
    assert resumo["mensagens_dlq"] == 1
    resumo_seguinte = janela.resumir(20.0)
    assert resumo_seguinte["etapas_ms"] == {}
    assert resumo_seguinte["mensagens_dlq"] == 0
