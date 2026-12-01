import json
import math
import os
import time
from datetime import UTC, datetime
from pathlib import Path

import psycopg
import yaml
from confluent_kafka import Consumer, KafkaException, TopicPartition

from src.common.metricas_consumo import JanelaConsumo, medir_latencias_ms
from src.consumers.campaign_metrics.agregacao import preparar_evento
from src.consumers.campaign_metrics.persistencia import gravar_lote

GRUPO = "campaign-metrics"


def gravar_e_confirmar_lote(
    consumer: Consumer, conexao: psycopg.Connection, lote: list[tuple]
) -> float:
    gravar_lote(conexao, [evento for _, evento, _, _ in lote])
    gravacao_s = time.monotonic()
    proximos = {}
    for mensagem, _, _, _ in lote:
        chave = (mensagem.topic(), mensagem.partition())
        proximos[chave] = max(proximos.get(chave, 0), mensagem.offset() + 1)
    offsets = [
        TopicPartition(topico, particao, offset)
        for (topico, particao), offset in sorted(proximos.items())
    ]
    resultados = consumer.commit(offsets=offsets, asynchronous=False)
    for particao in resultados:
        if particao.error is not None:
            raise KafkaException(particao.error)
    return gravacao_s


def executar_consumo(
    consumer: Consumer,
    conexao: psycopg.Connection,
    nome_topico: str,
    tamanho_lote: int,
    espera_lote_s: float,
) -> None:
    lote = []
    prazo = None
    metricas = JanelaConsumo(time.monotonic())

    def concluir_lote():
        gravacao_s = gravar_e_confirmar_lote(consumer, conexao, lote)
        metricas.registrar(
            [
                medir_latencias_ms(
                    evento["occurred_at"], lido_em, leitura_s, gravacao_s
                )
                for _, evento, lido_em, leitura_s in lote
            ]
        )

    def descartar_lote(_consumer, _particoes):
        nonlocal prazo
        # Mensagens sem commit serao relidas pelos membros responsaveis.
        lote.clear()
        prazo = None

    try:
        if tamanho_lote <= 0 or not math.isfinite(espera_lote_s) or espera_lote_s <= 0:
            raise ValueError("Tamanho e prazo do lote devem ser positivos e finitos")
        consumer.subscribe(
            [nome_topico], on_revoke=descartar_lote, on_lost=descartar_lote
        )
        while True:
            resumo = metricas.resumir(time.monotonic())
            if resumo is not None:
                print(
                    json.dumps({"metrica": "consumo", "grupo": GRUPO, **resumo}),
                    flush=True,
                )
            if lote and prazo is not None and time.monotonic() >= prazo:
                concluir_lote()
                lote.clear()
                prazo = None
                continue
            espera = (
                1.0 if prazo is None else min(1.0, max(0.0, prazo - time.monotonic()))
            )
            mensagem = consumer.poll(timeout=espera)
            if mensagem is None:
                continue
            lido_em = datetime.now(UTC)
            leitura_s = time.monotonic()
            if mensagem.error():
                raise KafkaException(mensagem.error())
            evento = preparar_evento(mensagem.value())
            if not lote:
                prazo = leitura_s + espera_lote_s
            lote.append((mensagem, evento, lido_em, leitura_s))
            if len(lote) >= tamanho_lote:
                concluir_lote()
                lote.clear()
                prazo = None
    finally:
        consumer.close()


def principal() -> None:
    tamanho_lote = int(os.environ.get("CAMPAIGN_METRICS_BATCH_SIZE", "100"))
    espera_lote_s = float(os.environ.get("CAMPAIGN_METRICS_BATCH_SECONDS", "1"))
    configuracao = yaml.safe_load(
        Path("config/topics.yaml").read_text(encoding="utf-8")
    )
    nome_topico = configuracao["topics"][0]["name"]
    configuracao_consumer = {
        "bootstrap.servers": os.environ["KAFKA_BOOTSTRAP_SERVERS"],
        "group.id": GRUPO,
        "enable.auto.commit": False,
        "enable.auto.offset.store": False,
        "auto.offset.reset": "earliest",
    }
    try:
        with psycopg.connect(
            host=os.environ.get("POSTGRES_HOST", "127.0.0.1"),
            port=int(os.environ.get("POSTGRES_PORT", "5432")),
            dbname=os.environ["POSTGRES_DB"],
            user=os.environ["POSTGRES_USER"],
            password=os.environ["POSTGRES_PASSWORD"],
            autocommit=True,
            connect_timeout=5,
        ) as conexao:
            consumer = Consumer(configuracao_consumer)
            executar_consumo(
                consumer, conexao, nome_topico, tamanho_lote, espera_lote_s
            )
    except KeyboardInterrupt:
        print("Consumo de metricas interrompido.")


if __name__ == "__main__":
    principal()
