import importlib
import json
from datetime import UTC, datetime
from unittest.mock import ANY, MagicMock, Mock, call

import pytest
from confluent_kafka import KafkaError, KafkaException

from src.consumers import consumo_em_lotes
from src.producer.publish_example import criar_evento


def criar_mensagem(particao=0, offset=20):
    mensagem = Mock(spec=["error", "value", "topic", "partition", "offset"])
    mensagem.error.return_value = None
    mensagem.value.return_value = json.dumps(criar_evento()).encode()
    mensagem.topic.return_value = "game-clickstream-events"
    mensagem.partition.return_value = particao
    mensagem.offset.return_value = offset
    return mensagem


@pytest.fixture(params=["campaign_metrics", "active_users"])
def modulo(request):
    return importlib.import_module(f"src.consumers.{request.param}.consumir_eventos")


@pytest.fixture
def ambiente(monkeypatch, modulo):
    consumer = Mock(spec=["subscribe", "poll", "commit", "close"])
    consumer.commit.return_value = []
    conexao = Mock()
    gravar = Mock(return_value=1)
    relogio = {"agora": 0.0}
    monkeypatch.setattr(modulo, "gravar_lote", gravar)
    monkeypatch.setattr(consumo_em_lotes.time, "monotonic", lambda: relogio["agora"])
    return consumer, conexao, gravar, relogio


def test_lote_confirma_por_particao_somente_apos_gravar(ambiente, modulo):
    consumer, conexao, gravar, _ = ambiente
    mensagens = [criar_mensagem(0, 20), criar_mensagem(1, 7), criar_mensagem(0, 21)]
    consumer.poll.side_effect = [*mensagens, KeyboardInterrupt()]
    ordem = Mock()
    ordem.attach_mock(gravar, "gravar")
    ordem.attach_mock(consumer.commit, "confirmar")
    with pytest.raises(KeyboardInterrupt):
        modulo.executar_consumo(consumer, conexao, "game-clickstream-events", 3, 1.0)
    ordem.assert_has_calls(
        [call.gravar(conexao, ANY), call.confirmar(offsets=ANY, asynchronous=False)]
    )
    assert len(gravar.call_args.args[1]) == 3
    offsets = consumer.commit.call_args.kwargs["offsets"]
    assert [(p.topic, p.partition, p.offset) for p in offsets] == [
        ("game-clickstream-events", 0, 22),
        ("game-clickstream-events", 1, 8),
    ]
    consumer.commit.assert_called_once()
    consumer.close.assert_called_once_with()


def test_fecha_lote_por_tempo_sem_nova_mensagem(ambiente, modulo):
    consumer, conexao, gravar, relogio = ambiente
    resultados = iter([criar_mensagem(), None, KeyboardInterrupt()])

    def consultar(timeout):
        resultado = next(resultados)
        if isinstance(resultado, BaseException):
            raise resultado
        if resultado is None:
            relogio["agora"] += timeout
        return resultado

    consumer.poll.side_effect = consultar
    with pytest.raises(KeyboardInterrupt):
        modulo.executar_consumo(consumer, conexao, "game-clickstream-events", 100, 1.0)
    gravar.assert_called_once()
    consumer.commit.assert_called_once()


@pytest.mark.parametrize(
    "erro", [RuntimeError("Falha SQL"), ValueError("Conflito de identidade")]
)
def test_falha_sql_nao_confirma_offset_nem_publica_na_dlq(ambiente, modulo, erro):
    consumer, conexao, gravar, _ = ambiente
    consumer.poll.side_effect = [criar_mensagem(), KeyboardInterrupt()]
    gravar.side_effect = erro
    produtor = Mock()
    with pytest.raises(type(erro), match=str(erro)):
        modulo.executar_consumo(
            consumer,
            conexao,
            "game-clickstream-events",
            1,
            1.0,
            produtor_dlq=produtor,
            nome_topico_dlq="destino",
        )
    produtor.produce.assert_not_called()
    consumer.commit.assert_not_called()
    consumer.close.assert_called_once()


@pytest.mark.parametrize("retorna_erro", [False, True])
def test_falha_commit_kafka_interrompe_apos_sql(ambiente, retorna_erro, modulo):
    consumer, conexao, gravar, _ = ambiente
    consumer.poll.side_effect = [criar_mensagem(), KeyboardInterrupt()]
    erro = KafkaError(KafkaError._FAIL, "Falha simulada")
    if retorna_erro:
        consumer.commit.return_value = [Mock(error=erro)]
    else:
        consumer.commit.side_effect = KafkaException(erro)
    with pytest.raises(KafkaException):
        modulo.executar_consumo(consumer, conexao, "game-clickstream-events", 1, 1.0)
    gravar.assert_called_once()
    consumer.close.assert_called_once()


def test_falha_kafka_na_leitura_nao_confirma_offset_nem_publica_na_dlq(
    ambiente, modulo
):
    consumer, conexao, gravar, _ = ambiente
    mensagem = criar_mensagem()
    mensagem.error.return_value = KafkaError(KafkaError._BAD_MSG, "Falha simulada")
    consumer.poll.side_effect = [mensagem, KeyboardInterrupt()]
    produtor = Mock()
    with pytest.raises(KafkaException):
        modulo.executar_consumo(
            consumer,
            conexao,
            "game-clickstream-events",
            1,
            1.0,
            produtor_dlq=produtor,
            nome_topico_dlq="destino",
        )
    produtor.produce.assert_not_called()
    gravar.assert_not_called()
    consumer.commit.assert_not_called()
    consumer.close.assert_called_once()


def test_interrupcao_deixa_lote_incompleto_para_releitura(ambiente, modulo):
    consumer, conexao, gravar, _ = ambiente
    consumer.poll.side_effect = [criar_mensagem(), KeyboardInterrupt()]
    with pytest.raises(KeyboardInterrupt):
        modulo.executar_consumo(consumer, conexao, "game-clickstream-events", 100, 1.0)
    gravar.assert_not_called()
    consumer.commit.assert_not_called()
    consumer.close.assert_called_once()


def test_rebalance_descarta_lote_nao_confirmado(ambiente, modulo):
    consumer, conexao, gravar, _ = ambiente
    resultados = iter([criar_mensagem(), None, KeyboardInterrupt()])

    def consultar(timeout):
        resultado = next(resultados)
        if isinstance(resultado, BaseException):
            raise resultado
        if resultado is None:
            consumer.subscribe.call_args.kwargs["on_revoke"](consumer, [])
        return resultado

    consumer.poll.side_effect = consultar
    with pytest.raises(KeyboardInterrupt):
        modulo.executar_consumo(consumer, conexao, "game-clickstream-events", 100, 1.0)
    gravar.assert_not_called()
    consumer.commit.assert_not_called()
    assert "on_lost" in consumer.subscribe.call_args.kwargs


@pytest.mark.parametrize(
    ("tamanho", "prazo"), [(0, 1), (1, 0), (1, float("nan")), (1, float("inf"))]
)
def test_rejeita_limites_invalidos(ambiente, tamanho, prazo, modulo):
    consumer, conexao, gravar, _ = ambiente
    with pytest.raises(ValueError):
        modulo.executar_consumo(
            consumer, conexao, "game-clickstream-events", tamanho, prazo
        )
    gravar.assert_not_called()
    consumer.close.assert_called_once()


def test_principal_configura_conexao_e_fecha_consumer(monkeypatch, ambiente, modulo):
    consumer, conexao, _, _ = ambiente
    for chave, valor in {
        "KAFKA_BOOTSTRAP_SERVERS": "kafka-teste:9092",
        "POSTGRES_DB": "teste",
        "POSTGRES_USER": "teste",
        "POSTGRES_PASSWORD": "senha_sintetica",
    }.items():
        monkeypatch.setenv(chave, valor)
    consumer.poll.side_effect = KeyboardInterrupt()
    fabrica = Mock(return_value=consumer)
    conectar = MagicMock()
    conectar.return_value.__enter__.return_value = conexao
    monkeypatch.setattr(consumo_em_lotes, "Consumer", fabrica)
    fabrica_dlq = Mock()
    monkeypatch.setattr(consumo_em_lotes, "Producer", fabrica_dlq)
    monkeypatch.setattr(consumo_em_lotes.psycopg, "connect", conectar)
    modulo.principal()
    configuracao = fabrica.call_args.args[0]
    assert (
        configuracao["group.id"]
        == {
            "src.consumers.campaign_metrics.consumir_eventos": "campaign-metrics",
            "src.consumers.active_users.consumir_eventos": "active-users",
        }[modulo.__name__]
    )
    assert configuracao["enable.auto.commit"] is False
    assert configuracao["enable.auto.offset.store"] is False
    fabrica_dlq.assert_called_once_with(
        {
            "bootstrap.servers": configuracao["bootstrap.servers"],
            "enable.idempotence": True,
            "allow.auto.create.topics": False,
        }
    )
    assert conectar.call_args.kwargs["autocommit"] is True
    consumer.close.assert_called_once()
    conectar.return_value.__exit__.assert_called_once()


@pytest.mark.parametrize("grupo", [None, "capacidade-grupo-teste"])
def test_resumo_mede_latencia_ate_sql_sem_incluir_commit_kafka(
    ambiente, modulo, monkeypatch, capsys, grupo
):
    consumer, conexao, gravar, relogio = ambiente
    mensagem = criar_mensagem()
    evento = criar_evento()
    evento["occurred_at"] = "2026-12-03T12:00:00Z"
    mensagem.value.return_value = json.dumps(evento).encode()
    leitura = datetime(2026, 12, 3, 12, 0, 1, tzinfo=UTC)
    monkeypatch.setattr(
        consumo_em_lotes, "datetime", Mock(now=Mock(return_value=leitura))
    )

    def atribuir(_topicos, *, on_assign, **_kwargs):
        relogio["agora"] = 1.0
        on_assign(consumer, [object()])

    def devolver_mensagem():
        relogio["agora"] = 2.0
        return mensagem

    def gravar_sql(*_args):
        relogio["agora"] = 2.25

    def confirmar_kafka(**_kwargs):
        relogio["agora"] = 3.0
        return []

    def chegar_ao_fim_do_intervalo():
        relogio["agora"] = 5.0

    consumer.subscribe.side_effect = atribuir
    gravar.side_effect = gravar_sql
    consumer.commit.side_effect = confirmar_kafka
    leituras = iter([devolver_mensagem, chegar_ao_fim_do_intervalo])

    def consultar(timeout):
        acao = next(leituras, None)
        if acao is None:
            raise KeyboardInterrupt
        return acao()

    consumer.poll.side_effect = consultar
    extras = {"grupo": grupo} if grupo else {}
    with pytest.raises(KeyboardInterrupt):
        modulo.executar_consumo(
            consumer, conexao, "game-clickstream-events", 1, 1.0, **extras
        )

    linhas = [json.loads(linha) for linha in capsys.readouterr().out.splitlines()]
    resumo = next(linha for linha in linhas if linha["metrica"] == "consumo")
    assert resumo["grupo"] == (grupo or modulo.GRUPO)
    assert resumo["mensagens_confirmadas"] == 1
    assert resumo["idade_leitura_media_ms"] == 1000.0
    assert resumo["ate_gravacao_media_ms"] == 1250.0
    marcos = [
        (linha["marco"], linha["tempo_s"])
        for linha in linhas
        if linha["metrica"] == "consumo_inicio"
    ]
    assert marcos == [("atribuicao", 1.0), ("primeira_mensagem", 2.0)]
    assert resumo["etapas_ms"]["gravacao_sql"]["p95"] == 250.0
    assert resumo["etapas_ms"]["commit_kafka"]["p95"] == 750.0
    assert all(linha["grupo"] == (grupo or modulo.GRUPO) for linha in linhas)
