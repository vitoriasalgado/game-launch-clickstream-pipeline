import importlib
import json
from unittest.mock import ANY, MagicMock, Mock, call

import pytest
from confluent_kafka import KafkaError, KafkaException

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
    monkeypatch.setattr(modulo.time, "monotonic", lambda: relogio["agora"])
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


def test_falha_sql_nao_confirma_offset(ambiente, modulo):
    consumer, conexao, gravar, _ = ambiente
    consumer.poll.side_effect = [criar_mensagem(), KeyboardInterrupt()]
    gravar.side_effect = RuntimeError("Falha SQL")
    with pytest.raises(RuntimeError, match="Falha SQL"):
        modulo.executar_consumo(consumer, conexao, "game-clickstream-events", 1, 1.0)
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


@pytest.mark.parametrize("erro_kafka", [False, True])
def test_mensagem_invalida_nao_avanca_offset(ambiente, erro_kafka, modulo):
    consumer, conexao, gravar, _ = ambiente
    mensagem = criar_mensagem()
    if erro_kafka:
        mensagem.error.return_value = KafkaError(KafkaError._BAD_MSG, "Falha simulada")
    else:
        mensagem.value.return_value = b"json invalido"
    consumer.poll.side_effect = [mensagem, KeyboardInterrupt()]
    with pytest.raises((ValueError, KafkaException)):
        modulo.executar_consumo(consumer, conexao, "game-clickstream-events", 1, 1.0)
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
    monkeypatch.setattr(modulo, "Consumer", fabrica)
    monkeypatch.setattr(modulo.psycopg, "connect", conectar)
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
    assert conectar.call_args.kwargs["autocommit"] is True
    consumer.close.assert_called_once()
    conectar.return_value.__exit__.assert_called_once()
