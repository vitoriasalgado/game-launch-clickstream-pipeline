import json
import os
import time
from datetime import UTC, datetime
from unittest.mock import Mock
from uuid import uuid4

import pytest
from confluent_kafka import (
    Consumer,
    KafkaError,
    KafkaException,
    Producer,
    TopicPartition,
)
from confluent_kafka.admin import AdminClient

from src.common.eventos import TIPOS_EVENTOS
from src.consumers.active_users.consumir_eventos import (
    executar_consumo as consumir_atividade,
)
from src.consumers.campaign_metrics.consumir_eventos import (
    executar_consumo as consumir_metricas,
)
from src.producer.publish_example import criar_evento


def test_groups_independentes_e_releitura_de_atividade(conexao):
    endereco = os.environ.get("TEST_KAFKA_BOOTSTRAP_SERVERS")
    if not endereco:
        pytest.skip("Defina TEST_KAFKA_BOOTSTRAP_SERVERS para executar com Kafka real")
    topico = "game-clickstream-events"
    prefixo = "validacao-atividade-" + uuid4().hex
    grupos = [prefixo + "-active", prefixo + "-campaign"]
    configuracao = {
        "bootstrap.servers": endereco,
        "enable.auto.commit": False,
        "enable.auto.offset.store": False,
        "auto.offset.reset": "earliest",
    }
    consulta = Consumer({**configuracao, "group.id": grupos[0]})
    try:
        metadados = consulta.list_topics(topico, timeout=10)
        assert len(metadados.topics[topico].partitions) == 6
        inicios = [
            TopicPartition(
                topico,
                p,
                consulta.get_watermark_offsets(TopicPartition(topico, p), timeout=10)[
                    1
                ],
            )
            for p in range(6)
        ]
    finally:
        consulta.close()

    def offsets(nome):
        consulta = Consumer({**configuracao, "group.id": nome})
        try:
            return [p.offset for p in consulta.committed(inicios, timeout=10)]
        finally:
            consulta.close()

    def consumir(nome, executar, falhar=False):
        consumer = Consumer({**configuracao, "group.id": nome})
        cliente = Mock(wraps=consumer)
        limite = time.monotonic() + 30

        def consultar(timeout):
            if time.monotonic() > limite:
                raise TimeoutError("Prazo da validacao Kafka excedido")
            return consumer.poll(timeout)

        def confirmar(**argumentos):
            resultados = consumer.commit(**argumentos)
            assert all(p.error is None for p in resultados)
            raise KeyboardInterrupt

        cliente.poll.side_effect = consultar
        cliente.commit.side_effect = (
            KafkaException(KafkaError(KafkaError._FAIL, "Falha injetada apos SQL"))
            if falhar
            else confirmar
        )
        with pytest.raises(KafkaException if falhar else KeyboardInterrupt):
            executar(cliente, conexao, topico, 6, 20.0)

    criados = []
    try:
        for nome in grupos:
            consulta = Consumer({**configuracao, "group.id": nome})
            try:
                consulta.assign(inicios)
                consulta.commit(offsets=inicios, asynchronous=False)
                criados.append(nome)
            finally:
                consulta.close()

        entregas = []
        produtor = Producer({"bootstrap.servers": endereco, "enable.idempotence": True})
        for particao, tipo in enumerate(TIPOS_EVENTOS):
            evento = criar_evento(
                tipo,
                usuario_id=f"{prefixo}-usuario-{particao // 2}",
                sessao_id=f"{prefixo}-sessao-{particao}",
            )
            evento["campaign_id"] = prefixo
            evento["occurred_at"] = "2026-12-01T12:07:34Z"
            produtor.produce(
                topico,
                key=evento["session_id"],
                value=json.dumps(evento),
                partition=particao,
                on_delivery=lambda erro, mensagem: entregas.append(erro),
            )
        assert produtor.flush(10) == 0
        assert entregas == [None] * 6
        iniciais = [p.offset for p in inicios]
        finais = [p.offset + 1 for p in inicios]

        consumir(grupos[0], consumir_atividade, falhar=True)
        assert offsets(grupos[0]) == iniciais
        assert conexao.execute(
            "SELECT count(*), count(DISTINCT user_id) FROM sessoes_ativas"
        ).fetchone() == (6, 3)

        consumir(grupos[1], consumir_metricas)
        assert offsets(grupos[1]) == finais
        assert offsets(grupos[0]) == iniciais
        assert conexao.execute(
            "SELECT sum(quantidade) FROM metricas_campanha"
        ).fetchone() == (6,)

        consumir(grupos[0], consumir_atividade)
        assert offsets(grupos[0]) == finais
        assert offsets(grupos[1]) == finais
        assert conexao.execute(
            "SELECT session_id, user_id, ultima_atividade FROM sessoes_ativas ORDER BY session_id"
        ).fetchall() == [
            (
                f"{prefixo}-sessao-{p}",
                f"{prefixo}-usuario-{p // 2}",
                datetime(2026, 12, 1, 12, 7, 34, tzinfo=UTC),
            )
            for p in range(6)
        ]
        assert conexao.execute(
            "SELECT sum(quantidade) FROM metricas_campanha"
        ).fetchone() == (6,)
        print(
            "Validacao real: 6 eventos, 6 sessoes, 3 usuarios; offsets independentes e replay sem alterar estado."
        )
    finally:
        if criados:
            administrador = AdminClient({"bootstrap.servers": endereco})
            futuros = administrador.delete_consumer_groups(criados, request_timeout=10)
            for futuro in futuros.values():
                futuro.result(timeout=15)
