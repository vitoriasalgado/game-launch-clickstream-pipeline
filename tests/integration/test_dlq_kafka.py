import json
import os
import time
from base64 import b64decode
from unittest.mock import Mock
from uuid import uuid4

import pytest
from confluent_kafka import Consumer, KafkaException, Producer, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic

from src.consumers import consumo_em_lotes
from src.consumers.campaign_metrics import agregacao, persistencia
from src.producer.publish_example import criar_evento


def test_retomada_apos_falha_na_dlq_real(conexao):
    endereco = os.environ.get("TEST_KAFKA_BOOTSTRAP_SERVERS")
    if not endereco:
        pytest.skip("Defina TEST_KAFKA_BOOTSTRAP_SERVERS para executar com Kafka real")

    identificador = "teste-dlq-" + uuid4().hex
    origem, destino, grupo = (
        f"{identificador}-{parte}" for parte in ("origem", "dlq", "grupo")
    )
    admin = AdminClient({"bootstrap.servers": endereco})
    topicos = [origem, destino]
    for futuro in admin.create_topics(
        [NewTopic(nome, num_partitions=1, replication_factor=1) for nome in topicos],
        request_timeout=10,
    ).values():
        futuro.result(timeout=15)

    configuracao = {
        "bootstrap.servers": endereco,
        "group.id": grupo,
        "enable.auto.commit": False,
        "enable.auto.offset.store": False,
        "auto.offset.reset": "earliest",
    }
    particao_origem = TopicPartition(origem, 0)
    produtor = Producer(
        {
            "bootstrap.servers": endereco,
            "enable.idempotence": True,
            "allow.auto.create.topics": False,
            "message.timeout.ms": 5000,
        }
    )
    payload = b"\xff\x00"
    entregas = []

    def executar(nome_dlq, *, parar_em=None):
        consumer = Consumer(configuracao)
        cliente = Mock(wraps=consumer)
        limite = time.monotonic() + 30

        def consultar(timeout):
            if time.monotonic() > limite:
                raise TimeoutError("Prazo de leitura excedido no teste da DLQ")
            return consumer.poll(timeout)

        def confirmar(*, offsets, asynchronous):
            confirmados = consumer.commit(offsets=offsets, asynchronous=asynchronous)
            assert all(particao.error is None for particao in confirmados)
            if confirmados[0].offset == parar_em:
                raise KeyboardInterrupt
            return confirmados

        cliente.poll.side_effect = consultar
        cliente.commit.side_effect = confirmar
        consumo_em_lotes.executar_consumo(
            cliente,
            conexao,
            origem,
            2,
            2.0,
            grupo=grupo,
            preparar_evento=agregacao.preparar_evento,
            gravar_lote=persistencia.gravar_lote,
            campo_instante="occurred_at",
            produtor_dlq=produtor,
            nome_topico_dlq=nome_dlq,
        )

    def gravados():
        return conexao.execute(
            "SELECT count(*) FROM eventos_contabilizados_campanha"
        ).fetchone()[0]

    def offset_confirmado():
        consulta = Consumer(configuracao)
        try:
            return consulta.committed([particao_origem], timeout=10)[0].offset
        finally:
            consulta.close()

    try:
        for conteudo in (
            json.dumps(criar_evento()),
            payload,
            json.dumps(criar_evento()),
        ):
            produtor.produce(
                origem,
                value=conteudo,
                on_delivery=lambda erro, _mensagem: entregas.append(erro),
            )
        assert produtor.flush(10) == 0
        assert entregas == [None, None, None]

        with pytest.raises(KafkaException):
            executar(f"{identificador}-inexistente")
        assert gravados() == 1
        assert offset_confirmado() == 1

        with pytest.raises(KeyboardInterrupt):
            executar(destino, parar_em=3)
        assert gravados() == 2
        assert offset_confirmado() == 3

        consulta_dlq = Consumer(configuracao)
        try:
            consulta_dlq.assign([TopicPartition(destino, 0, 0)])
            mensagem = consulta_dlq.poll(10)
            assert mensagem is not None and mensagem.error() is None
            envelope = json.loads(mensagem.value())
            assert b64decode(envelope.pop("payload_base64")) == payload
            assert envelope == {
                "grupo": grupo,
                "topico": origem,
                "particao": 0,
                "offset": 1,
                "motivo": "contrato_invalido",
                "detalhe": "Mensagem deve conter JSON valido",
            }
            assert json.loads(mensagem.key()) == [grupo, origem, 0, 1]
        finally:
            consulta_dlq.close()
    finally:
        delecoes = admin.delete_topics(topicos, request_timeout=10)
        delecoes.update(admin.delete_consumer_groups([grupo], request_timeout=10))
        for futuro in delecoes.values():
            futuro.result(timeout=15)
