import json
import math
import os
import time
from base64 import b64encode
from collections.abc import Callable
from datetime import UTC, datetime
from pathlib import Path

import psycopg
import yaml
from confluent_kafka import (
    Consumer,
    KafkaError,
    KafkaException,
    Message,
    Producer,
    TopicPartition,
)

from src.common.eventos import EventoInvalido, EventoNaoObjeto
from src.common.metricas_consumo import JanelaConsumo, medir_latencias_ms


def gravar_e_confirmar_lote(
    consumer: Consumer,
    conexao: psycopg.Connection,
    lote: list[tuple],
    gravar_lote: Callable[[psycopg.Connection, list[dict]], int],
    metricas: JanelaConsumo,
    inicio_lote_s: float,
) -> float:
    eventos = [evento for _, evento, _, _ in lote]
    inicio_sql_s = time.monotonic()
    gravar_lote(conexao, eventos)
    gravacao_s = time.monotonic()
    proximos = {}
    for mensagem, _, _, _ in lote:
        chave = (mensagem.topic(), mensagem.partition())
        proximos[chave] = max(proximos.get(chave, 0), mensagem.offset() + 1)
    offsets = [
        TopicPartition(topico, particao, offset)
        for (topico, particao), offset in sorted(proximos.items())
    ]
    inicio_commit_s = time.monotonic()
    confirmar_offsets(consumer, offsets)
    fim_commit_s = time.monotonic()
    metricas.registrar_etapa("formacao_lote", inicio_sql_s - inicio_lote_s)
    metricas.registrar_etapa("gravacao_sql", gravacao_s - inicio_sql_s)
    metricas.registrar_etapa("commit_kafka", fim_commit_s - inicio_commit_s)
    return gravacao_s


def confirmar_offsets(consumer: Consumer, offsets: list[TopicPartition]) -> None:
    resultados = consumer.commit(offsets=offsets, asynchronous=False)
    for particao in resultados:
        if particao.error is not None:
            raise KafkaException(particao.error)


def publicar_na_dlq(
    produtor: Producer,
    nome_topico: str,
    grupo: str,
    mensagem: Message,
    conteudo: bytes | None,
    detalhe: str,
) -> None:
    origem = {
        "grupo": grupo,
        "topico": mensagem.topic(),
        "particao": mensagem.partition(),
        "offset": mensagem.offset(),
        "motivo": "contrato_invalido",
        "detalhe": detalhe,
    }
    envelope = {
        **origem,
        "payload_base64": b64encode(conteudo).decode("ascii")
        if conteudo is not None
        else None,
    }
    entregas: list[KafkaError | None] = []

    def registrar_entrega(erro, _mensagem):
        entregas.append(erro)

    produtor.produce(
        nome_topico,
        key=json.dumps([grupo, origem["topico"], origem["particao"], origem["offset"]]),
        value=json.dumps(envelope),
        on_delivery=registrar_entrega,
    )
    if produtor.flush(10):
        raise TimeoutError("Prazo de entrega na DLQ excedido")
    if not entregas:
        raise RuntimeError("DLQ sem confirmacao de entrega")
    if entregas[0] is not None:
        raise KafkaException(entregas[0])
    print(json.dumps({"evento": "mensagem_dlq", **origem}), flush=True)


def executar_consumo(
    consumer: Consumer,
    conexao: psycopg.Connection,
    nome_topico: str,
    tamanho_lote: int,
    espera_lote_s: float,
    *,
    grupo: str,
    preparar_evento: Callable[[bytes], dict],
    gravar_lote: Callable[[psycopg.Connection, list[dict]], int],
    campo_instante: str,
    produtor_dlq: Producer | None = None,
    nome_topico_dlq: str | None = None,
) -> None:
    try:
        lote = []
        prazo = None
        inicio_consumo_s = time.monotonic()
        inicio_lote_s = inicio_consumo_s
        metricas = JanelaConsumo(inicio_consumo_s)
        primeira_mensagem = True

        def registrar_marco(marco, agora_s, **dados):
            print(
                json.dumps(
                    {
                        "metrica": "consumo_inicio",
                        "grupo": grupo,
                        "marco": marco,
                        "tempo_s": agora_s - inicio_consumo_s,
                        **dados,
                    }
                ),
                flush=True,
            )

        def atribuir(_consumer, particoes):
            registrar_marco("atribuicao", time.monotonic(), particoes=len(particoes))

        def concluir_lote():
            gravacao_s = gravar_e_confirmar_lote(
                consumer, conexao, lote, gravar_lote, metricas, inicio_lote_s
            )
            metricas.registrar(
                [
                    medir_latencias_ms(
                        evento[campo_instante], lido_em, leitura_s, gravacao_s
                    )
                    for _, evento, lido_em, leitura_s in lote
                ]
            )

        def descartar_lote(_consumer, _particoes):
            nonlocal prazo
            # Mensagens sem commit serao relidas pelos membros responsaveis.
            lote.clear()
            prazo = None

        if tamanho_lote <= 0 or not math.isfinite(espera_lote_s) or espera_lote_s <= 0:
            raise ValueError("Tamanho e prazo do lote devem ser positivos e finitos")
        if nome_topico_dlq == nome_topico:
            raise ValueError("O topico da DLQ deve ser diferente do topico de origem")
        consumer.subscribe(
            [nome_topico],
            on_assign=atribuir,
            on_revoke=descartar_lote,
            on_lost=descartar_lote,
        )
        while True:
            resumo = metricas.resumir(time.monotonic())
            if resumo is not None:
                print(
                    json.dumps({"metrica": "consumo", "grupo": grupo, **resumo}),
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
            if primeira_mensagem:
                registrar_marco("primeira_mensagem", leitura_s)
                primeira_mensagem = False
            conteudo = mensagem.value()
            inicio_preparo_s = time.monotonic()
            try:
                evento = preparar_evento(conteudo)
            except (EventoInvalido, EventoNaoObjeto) as erro:
                if produtor_dlq is None or nome_topico_dlq is None:
                    raise
                evento = None
                detalhe = str(erro)
            finally:
                metricas.registrar_etapa("preparo", time.monotonic() - inicio_preparo_s)
            if evento is None:
                if lote:
                    concluir_lote()
                    lote.clear()
                    prazo = None
                publicar_na_dlq(
                    produtor_dlq, nome_topico_dlq, grupo, mensagem, conteudo, detalhe
                )
                confirmar_offsets(
                    consumer,
                    [
                        TopicPartition(
                            mensagem.topic(),
                            mensagem.partition(),
                            mensagem.offset() + 1,
                        )
                    ],
                )
                metricas.registrar_rejeicao()
                continue
            if not lote:
                prazo = leitura_s + espera_lote_s
                inicio_lote_s = time.monotonic()
            lote.append((mensagem, evento, lido_em, leitura_s))
            if len(lote) >= tamanho_lote:
                concluir_lote()
                lote.clear()
                prazo = None
    finally:
        consumer.close()


def iniciar_consumo(
    *,
    grupo: str,
    prefixo_env: str,
    executar: Callable[..., None],
    mensagem_interrupcao: str,
) -> None:
    tamanho_lote = int(os.environ.get(f"{prefixo_env}_BATCH_SIZE", "100"))
    espera_lote_s = float(os.environ.get(f"{prefixo_env}_BATCH_SECONDS", "1"))
    configuracao = yaml.safe_load(
        Path("config/topics.yaml").read_text(encoding="utf-8")
    )
    topico_origem = configuracao["topics"][0]
    configuracao_consumer = {
        "bootstrap.servers": os.environ["KAFKA_BOOTSTRAP_SERVERS"],
        "group.id": grupo,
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
            produtor_dlq = Producer(
                {
                    "bootstrap.servers": configuracao_consumer["bootstrap.servers"],
                    "enable.idempotence": True,
                    "allow.auto.create.topics": False,
                }
            )
            nome_topico_dlq = topico_origem["dead_letter_topic"]
            nome_topico = topico_origem["name"]
            consumer = Consumer(configuracao_consumer)
            executar(
                consumer,
                conexao,
                nome_topico,
                tamanho_lote,
                espera_lote_s,
                produtor_dlq=produtor_dlq,
                nome_topico_dlq=nome_topico_dlq,
            )
    except KeyboardInterrupt:
        print(mensagem_interrupcao)
