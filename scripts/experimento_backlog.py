"""Mede formação e drenagem no Kafka local com um grupo temporário."""

import json
import os
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime
from threading import Event
from uuid import uuid4

import psycopg
from confluent_kafka import Consumer, Producer, TopicPartition
from confluent_kafka.admin import AdminClient

from src.consumers.campaign_metrics.consumir_eventos import executar_consumo
from src.producer.gerar_eventos import carregar_perfil, criar_sessoes, executar_carga

TOPICO = "game-clickstream-events"
PARTICOES = 6


def calcular_lag(fim: int, confirmado: int) -> int:
    if not 0 <= confirmado <= fim:
        raise ValueError("Offsets ausentes ou inconsistentes")
    return fim - confirmado


def registrar(**dados) -> None:
    print(json.dumps({"utc": datetime.now(UTC).isoformat(), **dados}), flush=True)


def medir_lag(
    cliente: Consumer, particoes: list[TopicPartition], fase: str, inicio: float
) -> int:
    confirmados = cliente.committed(particoes, timeout=5)
    por_particao = {}
    for particao in confirmados:
        if particao.error is not None:
            raise RuntimeError(str(particao.error))
        _, fim = cliente.get_watermark_offsets(particao, timeout=5)
        por_particao[particao.partition] = calcular_lag(fim, particao.offset)
    total = sum(por_particao.values())
    registrar(
        fase=fase,
        tempo_s=round(time.monotonic() - inicio, 3),
        lag_total=total,
        lag_por_particao=por_particao,
    )
    return total


class ConsumerDoEnsaio:
    def __init__(self, cliente: Consumer, parar: Event) -> None:
        self.cliente = cliente
        self.parar = parar

    def __getattr__(self, nome: str):
        return getattr(self.cliente, nome)

    def poll(self, timeout: float):
        if self.parar.is_set():
            raise KeyboardInterrupt
        return self.cliente.poll(timeout)


def consumir(config: dict, dsn: str, parar: Event) -> None:
    with psycopg.connect(dsn, autocommit=True) as conexao:
        cliente = ConsumerDoEnsaio(Consumer(config), parar)
        try:
            executar_consumo(
                cliente, conexao, TOPICO, 100, 1.0, grupo=config["group.id"]
            )
        except KeyboardInterrupt:
            pass


def principal() -> None:
    endereco = os.environ["KAFKA_BOOTSTRAP_SERVERS"]
    dsn = os.environ["BACKLOG_POSTGRES_DSN"]
    with psycopg.connect(dsn) as banco:
        for tabela in (
            "SELECT EXISTS (SELECT 1 FROM metricas_campanha)",
            "SELECT EXISTS (SELECT 1 FROM eventos_contabilizados_campanha)",
        ):
            if banco.execute(tabela).fetchone()[0]:
                raise ValueError("Use um banco de teste com o esquema vazio")

    grupo = f"backlog-{uuid4().hex}"
    config = {
        "bootstrap.servers": endereco,
        "group.id": grupo,
        "enable.auto.commit": False,
        "enable.auto.offset.store": False,
        "auto.offset.reset": "error",
    }
    perfil = carregar_perfil("normal")
    particoes = [TopicPartition(TOPICO, indice) for indice in range(PARTICOES)]
    cliente = Consumer(config)
    parar = Event()
    grupo_criado = False
    try:
        metadados = cliente.list_topics(timeout=5).topics.get(TOPICO)
        if not metadados or metadados.error or len(metadados.partitions) != PARTICOES:
            raise RuntimeError("O tópico precisa existir com seis partições")
        finais = [
            TopicPartition(
                p.topic, p.partition, cliente.get_watermark_offsets(p, timeout=5)[1]
            )
            for p in particoes
        ]
        cliente.assign(finais)
        grupo_criado = True
        if any(p.error for p in cliente.commit(offsets=finais, asynchronous=False)):
            raise RuntimeError("Falha ao inicializar os offsets do grupo de teste")
        cliente.unassign()

        registrar(
            fase="configuracao",
            grupo=grupo,
            topico=TOPICO,
            particoes=PARTICOES,
            consumers_na_formacao=0,
            consumers_na_recuperacao=1,
            perfil="normal",
        )
        inicio = time.monotonic()
        if medir_lag(cliente, particoes, "inicial", inicio):
            raise RuntimeError(
                "Já há eventos novos. Execute sem publicações concorrentes"
            )
        produtor = Producer(
            {
                "bootstrap.servers": endereco,
                "enable.idempotence": True,
                "allow.auto.create.topics": False,
                "message.timeout.ms": perfil["delivery_timeout_ms"],
            }
        )
        sessoes = criar_sessoes(perfil["active_sessions"])
        with ThreadPoolExecutor(max_workers=1) as executor:
            producao = executor.submit(
                executar_carga, produtor, TOPICO, perfil, sessoes
            )
            while not producao.done():
                time.sleep(1)
                medir_lag(cliente, particoes, "formacao", inicio)
            resumo = producao.result()
            registrar(fase="producao", **resumo)
            pendentes = medir_lag(cliente, particoes, "backlog_formado", inicio)
            if (
                not pendentes
                or pendentes != resumo["entregues"]
                or resumo["falhas_entrega"]
                or resumo["nao_enfileirados"]
                or resumo["pendentes"]
            ):
                raise RuntimeError("A carga não formou um backlog isolado e completo")

            inicio_drenagem = time.monotonic()
            consumidor = executor.submit(consumir, config, dsn, parar)
            try:
                while medir_lag(cliente, particoes, "drenagem", inicio_drenagem):
                    if consumidor.done():
                        consumidor.result()
                        raise RuntimeError("O consumer encerrou antes da drenagem")
                    if time.monotonic() - inicio_drenagem > 45:
                        raise TimeoutError(
                            "O backlog não zerou no prazo de 45 segundos"
                        )
                    time.sleep(0.5)
                duracao = time.monotonic() - inicio_drenagem
                registrar(
                    fase="recuperado",
                    tempo_recuperacao_s=round(duracao, 3),
                    taxa_drenagem_observada_msg_s=round(pendentes / duracao, 2),
                )
                # Aguarda a janela do Marco 7 para registrar latências se a drenagem for curta.
                parar.wait(max(0, 6.1 - duracao))
            finally:
                parar.set()
            consumidor.result(timeout=5)

        with psycopg.connect(dsn) as banco:
            total = banco.execute(
                "SELECT coalesce(sum(quantidade), 0) FROM metricas_campanha"
            ).fetchone()[0]
            if total != pendentes:
                raise RuntimeError(
                    "A contagem no PostgreSQL diverge do backlog inicial"
                )
            registrar(fase="validado", eventos_postgresql=int(total))
    finally:
        cliente.close()
        if grupo_criado:
            admin = AdminClient({"bootstrap.servers": endereco})
            admin.delete_consumer_groups([grupo], request_timeout=10)[grupo].result(
                timeout=15
            )


if __name__ == "__main__":
    principal()
