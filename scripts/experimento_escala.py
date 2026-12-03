"""Compara três tamanhos de grupo sobre o mesmo backlog sintético."""

import os
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from threading import Event
from uuid import uuid4

import psycopg
from confluent_kafka import Consumer, ConsumerGroupState, Producer, TopicPartition
from confluent_kafka.admin import AdminClient
from psycopg import sql

from scripts.experimento_backlog import (
    PARTICOES,
    TOPICO,
    consumir,
    medir_lag,
    registrar,
)
from src.producer.gerar_eventos import carregar_perfil, criar_sessoes, executar_carga

QUANTIDADES = (3, 6, 7)


def contar_ociosos(atribuicoes: list[list[int]]) -> int:
    if sorted(p for atribuicao in atribuicoes for p in atribuicao) != list(
        range(PARTICOES)
    ):
        raise ValueError("A atribuição deve cobrir cada partição exatamente uma vez")
    return sum(not atribuicao for atribuicao in atribuicoes)


def medir_rodada(
    admin: AdminClient,
    config: dict,
    dsn: str,
    esquema: str,
    quantidade: int,
    particoes: list[TopicPartition],
    entregues: int,
) -> None:
    grupo = config["group.id"]
    with psycopg.connect(dsn, autocommit=True) as banco:
        identificador = sql.Identifier(esquema)
        banco.execute(sql.SQL("CREATE SCHEMA {}").format(identificador))
        try:
            banco.execute(sql.SQL("SET search_path TO {}").format(identificador))
            banco.execute(Path("sql/init/001_schema.sql").read_text(encoding="utf-8"))
            dsn_rodada = psycopg.conninfo.make_conninfo(
                dsn, options=f"-c search_path={esquema}"
            )
            with Consumer(config) as observador:
                if (
                    medir_lag(
                        observador, particoes, "backlog_inicial", time.monotonic()
                    )
                    != entregues
                ):
                    raise RuntimeError(
                        "O backlog desta rodada diverge do lote publicado"
                    )

                parar = Event()
                with ThreadPoolExecutor(max_workers=quantidade) as executor:
                    registrar(fase="inicio_rodada", consumers=quantidade, grupo=grupo)
                    inicio = time.monotonic()
                    tarefas = [
                        executor.submit(
                            consumir,
                            {**config, "client.id": f"consumer-{i}"},
                            dsn_rodada,
                            parar,
                        )
                        for i in range(1, quantidade + 1)
                    ]
                    try:
                        while medir_lag(observador, particoes, "drenagem", inicio):
                            for tarefa in tarefas:
                                if tarefa.done():
                                    tarefa.result()
                                    raise RuntimeError(
                                        "Um consumer saiu antes da recuperação"
                                    )
                            if time.monotonic() - inicio > 45:
                                raise TimeoutError("O lag não zerou em 45 segundos")
                            time.sleep(0.25)
                        duracao = time.monotonic() - inicio
                        descricao = admin.describe_consumer_groups(
                            [grupo], request_timeout=5
                        )[grupo].result(timeout=8)
                        if (
                            descricao.state != ConsumerGroupState.STABLE
                            or len(descricao.members) != quantidade
                        ):
                            raise RuntimeError(
                                "Não foi possível observar o grupo completo e estável"
                            )
                        distribuicao = {
                            m.client_id: sorted(
                                p.partition
                                for p in m.assignment.topic_partitions
                                if p.topic == TOPICO
                            )
                            for m in sorted(
                                descricao.members, key=lambda m: m.client_id
                            )
                        }
                        if len(distribuicao) != quantidade:
                            raise RuntimeError(
                                "Os identificadores dos consumers precisam ser distintos"
                            )
                        ociosos = contar_ociosos(list(distribuicao.values()))
                        registrar(
                            fase="recuperado",
                            consumers=quantidade,
                            grupo=grupo,
                            lag_final=0,
                            tempo_recuperacao_s=round(duracao, 3),
                            throughput_msg_s=round(entregues / duracao, 2),
                            consumers_ociosos=ociosos,
                            particoes_por_consumer=distribuicao,
                        )
                        # Dá tempo para publicar um resumo de latência do consumer.
                        parar.wait(6.1)
                    finally:
                        parar.set()
                    for tarefa in tarefas:
                        tarefa.result(timeout=5)

            total = banco.execute(
                "SELECT coalesce(sum(quantidade), 0) FROM metricas_campanha"
            ).fetchone()[0]
            ids = banco.execute(
                "SELECT count(*) FROM eventos_contabilizados_campanha"
            ).fetchone()[0]
            if total != entregues or ids != entregues:
                raise RuntimeError(
                    "A contagem final no PostgreSQL diverge do lote publicado"
                )
            registrar(
                fase="validado", consumers=quantidade, eventos_postgresql=int(total)
            )
        finally:
            banco.execute(sql.SQL("DROP SCHEMA {} CASCADE").format(identificador))


def principal() -> None:
    endereco = os.environ["KAFKA_BOOTSTRAP_SERVERS"]
    dsn = os.environ["BACKLOG_POSTGRES_DSN"]
    prefixo = f"escala_{uuid4().hex}"
    base = {
        "bootstrap.servers": endereco,
        "enable.auto.commit": False,
        "enable.auto.offset.store": False,
        "auto.offset.reset": "error",
    }
    configs = {
        quantidade: {**base, "group.id": f"{prefixo}-{quantidade}"}
        for quantidade in QUANTIDADES
    }
    perfil = carregar_perfil("normal")
    particoes = [TopicPartition(TOPICO, i) for i in range(PARTICOES)]
    admin = AdminClient({"bootstrap.servers": endereco})
    grupos = []
    try:
        with Consumer(configs[QUANTIDADES[0]]) as cliente:
            meta = cliente.list_topics(timeout=5).topics.get(TOPICO)
            if not meta or meta.error or len(meta.partitions) != PARTICOES:
                raise RuntimeError("O tópico precisa existir com seis partições")
            inicios = [
                TopicPartition(
                    p.topic, p.partition, cliente.get_watermark_offsets(p, timeout=5)[1]
                )
                for p in particoes
            ]
        for config in configs.values():
            with Consumer(config) as cliente:
                cliente.assign(inicios)
                grupos.append(config["group.id"])
                if any(
                    p.error is not None
                    for p in cliente.commit(offsets=inicios, asynchronous=False)
                ):
                    raise RuntimeError(
                        "Falha ao inicializar offsets do grupo temporário"
                    )

        registrar(
            fase="configuracao",
            topico=TOPICO,
            particoes=PARTICOES,
            consumers=QUANTIDADES,
            perfil="normal",
        )
        produtor = Producer(
            {
                "bootstrap.servers": endereco,
                "enable.idempotence": True,
                "allow.auto.create.topics": False,
                "message.timeout.ms": perfil["delivery_timeout_ms"],
            }
        )
        resumo = executar_carga(
            produtor, TOPICO, perfil, criar_sessoes(perfil["active_sessions"])
        )
        registrar(fase="producao", **resumo)
        entregues = resumo["entregues"]
        if (
            not entregues
            or resumo["falhas_entrega"]
            or resumo["nao_enfileirados"]
            or resumo["pendentes"]
        ):
            raise RuntimeError("A publicação do lote falhou")
        for quantidade, config in configs.items():
            medir_rodada(
                admin,
                config,
                dsn,
                f"{prefixo}_{quantidade}",
                quantidade,
                particoes,
                entregues,
            )
    finally:
        if grupos:
            for futuro in admin.delete_consumer_groups(
                grupos, request_timeout=10
            ).values():
                futuro.result(timeout=15)


if __name__ == "__main__":
    principal()
