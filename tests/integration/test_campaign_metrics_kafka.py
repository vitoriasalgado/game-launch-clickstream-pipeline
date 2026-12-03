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
from src.consumers.campaign_metrics.consumir_eventos import executar_consumo
from src.producer.publish_example import criar_evento


def test_reprocessamento_real_apos_gravar_sem_confirmar_kafka(conexao):
    endereco = os.environ.get("TEST_KAFKA_BOOTSTRAP_SERVERS")
    if not endereco:
        pytest.skip("Defina TEST_KAFKA_BOOTSTRAP_SERVERS para executar com Kafka real")
    nome_topico = "game-clickstream-events"
    nome_group = "validacao-campaign-" + uuid4().hex
    configuracao = {
        "bootstrap.servers": endereco,
        "group.id": nome_group,
        "enable.auto.commit": False,
        "enable.auto.offset.store": False,
        "auto.offset.reset": "earliest",
    }
    consulta = Consumer(configuracao)
    try:
        metadados = consulta.list_topics(nome_topico, timeout=10)
        assert len(metadados.topics[nome_topico].partitions) == 6
        inicios = []
        for particao in range(6):
            _, fim = consulta.get_watermark_offsets(
                TopicPartition(nome_topico, particao), timeout=10
            )
            inicios.append(TopicPartition(nome_topico, particao, fim))
        consulta.assign(inicios)
        consulta.commit(offsets=inicios, asynchronous=False)
    finally:
        consulta.close()

    try:
        entregas = []
        produtor = Producer({"bootstrap.servers": endereco, "enable.idempotence": True})
        eventos = []
        for particao, tipo in enumerate(TIPOS_EVENTOS):
            evento = criar_evento(
                tipo, sessao_id=f"sessao_sintetica_{nome_group}_{particao}"
            )
            evento["campaign_id"] = nome_group
            evento["occurred_at"] = (
                "2026-11-30T12:03:47.123456+00:00"
                if particao < 4
                else "2026-11-30T12:04:23+00:00"
            )
            if particao == 0:
                del evento["page"]
            eventos.append(evento)
            produtor.produce(
                nome_topico,
                key=evento["session_id"],
                value=json.dumps(evento),
                partition=particao,
                on_delivery=lambda erro, mensagem: entregas.append(erro),
            )
        assert produtor.flush(10) == 0
        assert entregas == [None] * 6

        consumer = Consumer(configuracao)
        cliente = Mock(wraps=consumer)
        limite = time.monotonic() + 30

        def consultar(timeout):
            if time.monotonic() > limite:
                raise TimeoutError("Prazo da validacao Kafka excedido")
            return consumer.poll(timeout)

        cliente.poll.side_effect = consultar
        cliente.commit.side_effect = KafkaException(
            KafkaError(
                KafkaError._FAIL, "Falha de commit injetada apos gravar no PostgreSQL"
            )
        )
        with pytest.raises(KafkaException):
            executar_consumo(cliente, conexao, nome_topico, 6, 20.0)
        assert conexao.execute(
            "SELECT count(*) FROM eventos_contabilizados_campanha"
        ).fetchone() == (6,)
        assert conexao.execute(
            "SELECT sum(quantidade) FROM metricas_campanha"
        ).fetchone() == (6,)

        consulta = Consumer(configuracao)
        try:
            confirmados = consulta.committed(inicios, timeout=10)
            assert [p.offset for p in confirmados] == [p.offset for p in inicios]
        finally:
            consulta.close()

        consumer = Consumer(configuracao)
        cliente = Mock(wraps=consumer)
        limite = time.monotonic() + 30
        cliente.poll.side_effect = consultar

        def confirmar(**argumentos):
            resultados = consumer.commit(**argumentos)
            assert all(p.error is None for p in resultados)
            raise KeyboardInterrupt

        cliente.commit.side_effect = confirmar
        with pytest.raises(KeyboardInterrupt):
            executar_consumo(cliente, conexao, nome_topico, 6, 20.0)

        assert conexao.execute(
            "SELECT count(*) FROM eventos_contabilizados_campanha"
        ).fetchone() == (6,)
        assert conexao.execute(
            "SELECT sum(quantidade) FROM metricas_campanha"
        ).fetchone() == (6,)
        linhas = conexao.execute(
            "SELECT inicio_janela, campaign_id, page, event_type, quantidade "
            "FROM metricas_campanha ORDER BY event_type"
        ).fetchall()
        minuto_3 = datetime(2026, 11, 30, 12, 3, tzinfo=UTC)
        minuto_4 = datetime(2026, 11, 30, 12, 4, tzinfo=UTC)
        esperadas = [
            (minuto_3, nome_group, "pagina_nao_informada", "game_page_view", 1),
            (minuto_3, nome_group, "game-detail", "trailer_play", 1),
            (minuto_3, nome_group, "game-detail", "wishlist_added", 1),
            (minuto_3, nome_group, "editions", "edition_compared", 1),
            (minuto_4, nome_group, "checkout", "preorder_checkout_started", 1),
            (minuto_4, nome_group, "checkout", "preorder_completed", 1),
        ]
        assert linhas == sorted(esperadas, key=lambda linha: linha[3])
        consulta = Consumer(configuracao)
        try:
            confirmados = consulta.committed(inicios, timeout=10)
            assert [p.offset for p in confirmados] == [p.offset + 1 for p in inicios]
        finally:
            consulta.close()
        print(
            f"Validacao real: 6 eventos, 6 partitions, 2 janelas, 6 contagens apos releitura; group={nome_group}"
        )
    finally:
        administrador = AdminClient({"bootstrap.servers": endereco})
        futuro = administrador.delete_consumer_groups([nome_group], request_timeout=10)[
            nome_group
        ]
        futuro.result(timeout=15)
