import json
from base64 import b64decode
from unittest.mock import Mock, call

import pytest
from confluent_kafka import KafkaError, KafkaException

from src.consumers import consumo_em_lotes
from src.consumers.campaign_metrics import agregacao
from src.producer.publish_example import criar_evento


def criar_mensagem(offset, conteudo):
    mensagem = Mock(spec=["error", "value", "topic", "partition", "offset"])
    mensagem.error.return_value = None
    mensagem.value.return_value = conteudo
    mensagem.topic.return_value = "origem"
    mensagem.partition.return_value = 2
    mensagem.offset.return_value = offset
    return mensagem


@pytest.mark.parametrize("falha_entrega", [None, "callback", "timeout", "sem_callback"])
def test_offset_invalido_depende_da_entrega_na_dlq(falha_entrega, capsys):
    conteudo = b"\xff marcador-do-payload"
    consumer = Mock()
    consumer.commit.return_value = []
    consumer.poll.side_effect = [
        criar_mensagem(10, json.dumps(criar_evento()).encode()),
        criar_mensagem(11, conteudo),
        criar_mensagem(12, json.dumps(criar_evento()).encode()),
        KeyboardInterrupt(),
    ]
    produtor = Mock()
    gravar = Mock(return_value=1)
    ordem = Mock()
    ordem.attach_mock(gravar, "gravar")
    ordem.attach_mock(consumer.commit, "confirmar")
    ordem.attach_mock(produtor.produce, "publicar")
    ordem.attach_mock(produtor.flush, "aguardar")

    def aguardar(timeout):
        if falha_entrega == "timeout":
            return 1
        if falha_entrega != "sem_callback":
            erro = KafkaError(KafkaError._FAIL) if falha_entrega == "callback" else None
            produtor.produce.call_args.kwargs["on_delivery"](erro, None)
        return 0

    produtor.flush.side_effect = aguardar
    with pytest.raises(
        {
            "callback": KafkaException,
            "timeout": TimeoutError,
            "sem_callback": RuntimeError,
        }.get(falha_entrega, KeyboardInterrupt)
    ):
        consumo_em_lotes.executar_consumo(
            consumer,
            Mock(),
            "origem",
            3,
            1.0,
            grupo="teste",
            preparar_evento=agregacao.preparar_evento,
            gravar_lote=gravar,
            campo_instante="occurred_at",
            produtor_dlq=produtor,
            nome_topico_dlq="destino",
        )
    assert [item[0] for item in ordem.mock_calls] == [
        "gravar",
        "confirmar",
        "publicar",
        "aguardar",
    ] + (["confirmar"] if falha_entrega is None else [])
    assert [
        item.kwargs["offsets"][0].offset for item in consumer.commit.call_args_list
    ] == ([11, 12] if falha_entrega is None else [11])
    assert len(gravar.call_args.args[1]) == 1
    assert produtor.produce.call_args.args == ("destino",)
    assert json.loads(produtor.produce.call_args.kwargs["key"]) == [
        "teste",
        "origem",
        2,
        11,
    ]
    envelope = json.loads(produtor.produce.call_args.kwargs["value"])
    assert b64decode(envelope.pop("payload_base64")) == conteudo
    assert envelope == {
        "grupo": "teste",
        "topico": "origem",
        "particao": 2,
        "offset": 11,
        "motivo": "contrato_invalido",
        "detalhe": "Mensagem deve conter JSON valido",
    }
    assert "marcador-do-payload" not in capsys.readouterr().out
    consumer.close.assert_called_once()


def test_fecha_consumer_quando_inicializacao_do_loop_falha(monkeypatch):
    consumer = Mock()
    monkeypatch.setattr(
        consumo_em_lotes,
        "JanelaConsumo",
        Mock(side_effect=RuntimeError("falha ao iniciar")),
    )
    with pytest.raises(RuntimeError, match="falha ao iniciar"):
        consumo_em_lotes.executar_consumo(
            consumer,
            Mock(),
            "origem",
            1,
            1.0,
            grupo="teste",
            preparar_evento=Mock(),
            gravar_lote=Mock(),
            campo_instante="occurred_at",
        )
    assert consumer.mock_calls == [call.close()]


def test_falha_interna_no_preparo_nao_vai_para_dlq():
    consumer = Mock()
    consumer.poll.return_value = criar_mensagem(10, b"evento")
    produtor = Mock()
    with pytest.raises(ValueError, match="erro interno"):
        consumo_em_lotes.executar_consumo(
            consumer,
            Mock(),
            "origem",
            1,
            1.0,
            grupo="teste",
            preparar_evento=Mock(side_effect=ValueError("erro interno")),
            gravar_lote=Mock(),
            campo_instante="occurred_at",
            produtor_dlq=produtor,
            nome_topico_dlq="destino",
        )

    produtor.produce.assert_not_called()
    consumer.commit.assert_not_called()
    consumer.close.assert_called_once()


def test_dlq_nao_pode_republicar_para_o_topico_de_origem():
    consumer = Mock()
    consumer.poll.side_effect = KeyboardInterrupt()
    with pytest.raises(ValueError, match="DLQ deve ser diferente"):
        consumo_em_lotes.executar_consumo(
            consumer,
            Mock(),
            "origem",
            1,
            1.0,
            grupo="teste",
            preparar_evento=Mock(),
            gravar_lote=Mock(),
            campo_instante="occurred_at",
            produtor_dlq=Mock(),
            nome_topico_dlq="origem",
        )
    consumer.subscribe.assert_not_called()
    consumer.close.assert_called_once()
