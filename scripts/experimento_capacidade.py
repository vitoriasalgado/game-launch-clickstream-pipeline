"""Exercita a capacidade local com tópicos, grupos e schemas descartáveis."""

import argparse
import os
import time
from concurrent.futures import ProcessPoolExecutor, ThreadPoolExecutor
from contextlib import ExitStack
from multiprocessing import get_context
from pathlib import Path
from threading import Event
from uuid import uuid4

import psycopg
from confluent_kafka import Consumer, ConsumerGroupState, Producer, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic
from psycopg import sql

from scripts.experimento_backlog import (
    PARTICOES,
    ConsumerDoEnsaio,
    calcular_lag,
    registrar,
)
from scripts.experimento_escala import QUANTIDADES, contar_ociosos
from src.consumers import consumo_em_lotes
from src.consumers.campaign_metrics.agregacao import preparar_evento
from src.consumers.campaign_metrics.consumir_eventos import executar_consumo
from src.consumers.campaign_metrics.persistencia import gravar_lote
from src.producer.gerar_eventos import carregar_perfil, criar_sessoes, executar_carga

INTERVALO_S = 0.25
SESSOES = 6000
MODOS = ("threads", "processos")
LOTES = (100, 500, 1000)
_parar_processo = None


def configurar_parada_processo(parar) -> None:
    global _parar_processo
    _parar_processo = parar


def rodadas_contencao():
    for repeticao in range(3):
        ordem = QUANTIDADES[repeticao:] + QUANTIDADES[:repeticao]
        for quantidade in ordem:
            modos = (
                MODOS
                if (repeticao + QUANTIDADES.index(quantidade)) % 2 == 0
                else MODOS[::-1]
            )
            for modo in modos:
                yield "escala", repeticao + 1, quantidade, modo, 100
        for lote in LOTES[repeticao:] + LOTES[:repeticao]:
            yield "lotes", repeticao + 1, 6, "threads", lote


class ConsumerCapacidade(ConsumerDoEnsaio):
    def __init__(self, config, parar, inicio) -> None:
        super().__init__(Consumer(config), parar)
        self.inicio = inicio
        self.identidade = {
            "grupo": config["group.id"],
            "cliente": config["client.id"],
            "pid": os.getpid(),
        }
        self.marcos = set()

    def registrar_marco(self, nome, **dados) -> None:
        if nome not in self.marcos:
            self.marcos.add(nome)
            registrar(
                fase=nome,
                tempo_s=time.monotonic() - self.inicio,
                **self.identidade,
                **dados,
            )

    def subscribe(self, topicos, *, on_assign=None, **callbacks) -> None:
        def atribuir(cliente, particoes):
            self.registrar_marco(
                "atribuicao", particoes=sorted(p.partition for p in particoes)
            )
            if on_assign is not None:
                on_assign(cliente, particoes)

        self.cliente.subscribe(topicos, on_assign=atribuir, **callbacks)

    def poll(self, timeout):
        self.registrar_marco("primeiro_poll")
        mensagem = super().poll(timeout)
        if mensagem is not None and mensagem.error() is None:
            self.registrar_marco("primeira_mensagem")
        return mensagem


class ConsumerContencao(ConsumerCapacidade):
    def __init__(self, config, parar, inicio) -> None:
        super().__init__(config, parar, inicio)
        self.ultimo_sql_s = None
        self.ultimo_commit_s = None
        self.lotes = 0
        self.gravados = 0

    def gravar_lote(self, conexao, eventos):
        gravados = gravar_lote(conexao, eventos)
        self.ultimo_sql_s = time.monotonic() - self.inicio
        self.lotes += 1
        self.gravados += gravados
        return gravados

    def commit(self, **opcoes):
        resultados = self.cliente.commit(**opcoes)
        if resultados and all(p.error is None for p in resultados):
            self.ultimo_commit_s = time.monotonic() - self.inicio
        return resultados


def consumir_contencao(config, dsn, topico, parar, inicio, lote):
    with psycopg.connect(
        dsn,
        autocommit=True,
        connect_timeout=5,
        application_name=config["group.id"],
    ) as conexao:
        consumidor = ConsumerContencao(
            config, _parar_processo if parar is None else parar, inicio
        )
        try:
            consumo_em_lotes.executar_consumo(
                consumidor,
                conexao,
                topico,
                lote,
                1.0,
                grupo=config["group.id"],
                preparar_evento=preparar_evento,
                gravar_lote=consumidor.gravar_lote,
                campo_instante="occurred_at",
            )
        except KeyboardInterrupt:
            pass
        return {
            **consumidor.identidade,
            "ultimo_sql_s": consumidor.ultimo_sql_s,
            "ultimo_commit_s": consumidor.ultimo_commit_s,
            "lotes": consumidor.lotes,
            "gravados": consumidor.gravados,
        }


def consumir(config, dsn, topico, parar, inicio) -> None:
    with psycopg.connect(dsn, autocommit=True, connect_timeout=5) as conexao:
        consumidor = ConsumerCapacidade(config, parar, inicio)
        try:
            executar_consumo(
                consumidor, conexao, topico, 100, 1.0, grupo=config["group.id"]
            )
        except KeyboardInterrupt:
            pass


def publicar(endereco, topico, perfil):
    produtor = Producer(
        {
            "bootstrap.servers": endereco,
            "enable.idempotence": True,
            "allow.auto.create.topics": False,
            "message.timeout.ms": perfil["delivery_timeout_ms"],
        }
    )
    inicio = time.monotonic()
    resumo = executar_carga(produtor, topico, perfil, criar_sessoes(SESSOES))
    fim = time.monotonic()
    registrar(fase="producao", **resumo)
    if not resumo["entregues"] or any(
        resumo[chave] for chave in ("falhas_entrega", "nao_enfileirados", "pendentes")
    ):
        raise RuntimeError("A carga não foi publicada integralmente")
    return resumo["entregues"], inicio, fim


def amostrar(cliente, particoes, fase, inicio):
    confirmados = cliente.committed(particoes, timeout=5)
    fins = [cliente.get_watermark_offsets(p, timeout=5)[1] for p in confirmados]
    offsets = [p.offset for p in confirmados]
    if any(p.error is not None for p in confirmados):
        raise RuntimeError("Falha ao consultar offsets confirmados")
    lags = [
        calcular_lag(fim, offset) for fim, offset in zip(fins, offsets, strict=True)
    ]
    instante = time.monotonic()
    registrar(
        fase=fase,
        tempo_s=instante - inicio,
        fim_particoes=fins,
        confirmados_particoes=offsets,
        lag_por_particao=lags,
        lag_total=sum(lags),
    )
    return instante, sum(fins), sum(offsets)


def atribuicoes(admin, grupo, quantidade):
    estado = admin.describe_consumer_groups([grupo], request_timeout=5)[grupo].result(
        timeout=6
    )
    if estado.state != ConsumerGroupState.STABLE or len(estado.members) != quantidade:
        return None
    distribuicao = {
        membro.client_id: sorted(
            p.partition for p in membro.assignment.topic_partitions
        )
        for membro in estado.members
    }
    if len(distribuicao) != quantidade:
        raise RuntimeError("Os identificadores dos consumers devem ser distintos")
    return distribuicao, contar_ociosos(list(distribuicao.values()))


def conferir_tarefas(tarefas) -> None:
    for tarefa in tarefas:
        if tarefa.done():
            tarefa.result()
            raise RuntimeError("Um consumer encerrou antes da drenagem")


def amostrar_postgres(banco, grupo, inicio) -> None:
    linhas = banco.execute(
        """
        SELECT pid, state, wait_event_type, wait_event,
               CASE WHEN wait_event_type = 'Lock' THEN pg_blocking_pids(pid)
                    ELSE ARRAY[]::integer[] END
        FROM pg_stat_activity
        WHERE application_name = %s
        ORDER BY pid
        """,
        (grupo,),
    )
    registrar(
        fase="esperas_postgres",
        grupo=grupo,
        tempo_s=time.monotonic() - inicio,
        sessoes=[
            {
                "pid": pid,
                "estado": estado,
                "tipo": tipo,
                "evento": evento,
                "bloqueadores": impedem,
            }
            for pid, estado, tipo, evento, impedem in linhas
        ],
    )


def registrar_finais(resultados, entregues):
    ativos = [r for r in resultados if r["gravados"]]
    if sum(r["gravados"] for r in resultados) != entregues or any(
        r["ultimo_sql_s"] is None
        or r["ultimo_commit_s"] is None
        or r["ultimo_commit_s"] < r["ultimo_sql_s"]
        for r in ativos
    ):
        raise RuntimeError("Os marcos dos workers divergem do lote recuperado")
    registrar(
        fase="finais_workers",
        grupo=resultados[0]["grupo"],
        ultimo_sql_s=max(r["ultimo_sql_s"] for r in ativos),
        ultimo_commit_s=max(r["ultimo_commit_s"] for r in ativos),
        workers=resultados,
    )


def medir(
    admin,
    config,
    dsn,
    particoes,
    quantidade,
    modo,
    *,
    perfil=None,
    entregues=0,
    lote=None,
    repeticao=None,
    comparacao=None,
):
    grupo = config["group.id"]
    topico = particoes[0].topic
    contexto = get_context("spawn")
    with ExitStack() as recursos:
        opcoes_executor = {}
        if modo == "processos":
            if lote is None:
                parar = recursos.enter_context(contexto.Manager()).Event()
            else:
                parar = contexto.Event()
                opcoes_executor = {
                    "initializer": configurar_parada_processo,
                    "initargs": (parar,),
                }
            executor = recursos.enter_context(
                ProcessPoolExecutor(
                    max_workers=quantidade, mp_context=contexto, **opcoes_executor
                )
            )
        else:
            parar = Event()
            executor = recursos.enter_context(
                ThreadPoolExecutor(max_workers=quantidade)
            )
        observador = recursos.enter_context(Consumer(config))
        observador.assign(particoes)
        if any(
            p.error for p in observador.commit(offsets=particoes, asynchronous=False)
        ):
            raise RuntimeError("Falha ao inicializar offsets no tópico isolado")
        observador.unassign()
        produtor = recursos.enter_context(ThreadPoolExecutor(max_workers=1))
        banco = (
            recursos.enter_context(
                psycopg.connect(dsn, autocommit=True, connect_timeout=5)
            )
            if lote is not None
            else None
        )

        inicio = time.monotonic()
        registrar(
            fase="inicio_rodada",
            grupo=grupo,
            modo=modo,
            consumers=quantidade,
            lote=lote,
            repeticao=repeticao,
            comparacao=comparacao,
        )
        _, publicados, confirmados = amostrar(observador, particoes, "inicial", inicio)
        if publicados != entregues or confirmados:
            raise RuntimeError("O estado inicial da rodada diverge da carga prevista")

        inicio = time.monotonic()
        tarefas = []
        try:
            for i in range(quantidade):
                tarefas.append(
                    executor.submit(
                        consumir if lote is None else consumir_contencao,
                        {**config, "client.id": f"consumer-{i + 1}"},
                        dsn,
                        topico,
                        None if opcoes_executor else parar,
                        inicio,
                        *((lote,) if lote is not None else ()),
                    )
                )

            producao = None
            distribuicao = None
            ultima_amostra = None
            dados_producao = None
            while time.monotonic() - inicio < 120:
                conferir_tarefas(tarefas)
                if distribuicao is None:
                    distribuicao = atribuicoes(admin, grupo, quantidade)
                    if distribuicao is not None:
                        atribuicao, ociosos = distribuicao
                        registrar(
                            fase="grupo_estavel",
                            tempo_s=time.monotonic() - inicio,
                            particoes_por_consumer=atribuicao,
                            ociosos=ociosos,
                        )

                fase = (
                    "simultaneo" if producao and dados_producao is None else "drenagem"
                )
                ultima_amostra = amostrar(observador, particoes, fase, inicio)
                instante, publicados, confirmados = ultima_amostra
                if perfil and producao is None and distribuicao is not None:
                    if publicados or confirmados:
                        raise RuntimeError("A produção deve iniciar com lag zero")
                    producao = produtor.submit(
                        publicar, config["bootstrap.servers"], topico, perfil
                    )
                if producao and dados_producao is None and producao.done():
                    dados_producao = producao.result()
                    entregues, inicio_producao, fim_producao = dados_producao
                    registrar(
                        fase="janela_producao",
                        inicio_s=inicio_producao - inicio,
                        fim_s=fim_producao - inicio,
                    )
                if banco is not None:
                    amostrar_postgres(banco, grupo, inicio)
                if (
                    confirmados == publicados == entregues
                    and entregues
                    and distribuicao
                ):
                    break
                parar.wait(INTERVALO_S)
            else:
                raise TimeoutError("O grupo não recuperou o lag em 120 segundos")

            duracao = instante - inicio
            registrar(
                fase="recuperado",
                entregues=entregues,
                tempo_desde_acionamento_s=duracao,
                tempo_desde_fim_producao_s=(
                    max(0, instante - dados_producao[2]) if dados_producao else None
                ),
            )
            # A janela periódica ainda pode conter o último lote confirmado.
            if lote is None:
                parar.wait(5.1)
                conferir_tarefas(tarefas)
        finally:
            parar.set()
        resultados = [tarefa.result(timeout=10) for tarefa in tarefas]
        if lote is not None:
            registrar_finais(resultados, entregues)
    return entregues


def rodar(admin, base, dsn, particoes, grupo, quantidade, modo, **carga) -> None:
    identificador = sql.Identifier(grupo)
    with psycopg.connect(dsn, autocommit=True, connect_timeout=5) as banco:
        banco.execute(sql.SQL("CREATE SCHEMA {}").format(identificador))
        try:
            banco.execute(sql.SQL("SET search_path TO {}").format(identificador))
            banco.execute(Path("sql/init/001_schema.sql").read_text(encoding="utf-8"))
            dsn_rodada = psycopg.conninfo.make_conninfo(
                dsn, options=f"-c search_path={grupo}"
            )
            entregues = medir(
                admin,
                {**base, "group.id": grupo},
                dsn_rodada,
                particoes,
                quantidade,
                modo,
                **carga,
            )
            total = banco.execute(
                "SELECT coalesce(sum(quantidade), 0) FROM metricas_campanha"
            ).fetchone()[0]
            ids = banco.execute(
                "SELECT count(*) FROM eventos_contabilizados_campanha"
            ).fetchone()[0]
            if total != entregues or ids != entregues:
                raise RuntimeError("Os totais no PostgreSQL divergem do lote publicado")
            registrar(fase="validado", grupo=grupo, agregados=int(total), ids=ids)
        finally:
            banco.execute(sql.SQL("DROP SCHEMA {} CASCADE").format(identificador))


def principal() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "cenario", choices=("campaign_trailer", "viral_peak", "escala", "contencao")
    )
    args = parser.parse_args()
    endereco = os.environ["KAFKA_BOOTSTRAP_SERVERS"]
    dsn = os.environ["BACKLOG_POSTGRES_DSN"]
    nome = f"capacidade_{uuid4().hex[:12]}"
    particoes = [TopicPartition(nome, i, 0) for i in range(PARTICOES)]
    escala = args.cenario in ("escala", "contencao")
    perfil = carregar_perfil("campaign_trailer" if escala else args.cenario)
    if args.cenario == "viral_peak":
        perfil["duration_seconds"] = 3
    perfil["active_sessions"] = SESSOES
    base = {
        "bootstrap.servers": endereco,
        "enable.auto.commit": False,
        "enable.auto.offset.store": False,
        "allow.auto.create.topics": False,
        "auto.offset.reset": "error",
    }
    admin = AdminClient({"bootstrap.servers": endereco})
    admin.create_topics([NewTopic(nome, PARTICOES, 1)], operation_timeout=10)[
        nome
    ].result(timeout=15)
    grupos = []
    try:
        registrar(
            fase="configuracao",
            cenario=args.cenario,
            topico=nome,
            particoes=PARTICOES,
            sessoes=SESSOES,
            intervalo_amostras_s=INTERVALO_S,
        )
        if args.cenario == "contencao":
            entregues, _, _ = publicar(endereco, nome, perfil)
            for indice, (comparacao, repeticao, quantidade, modo, lote) in enumerate(
                rodadas_contencao(), 1
            ):
                grupo = f"{nome}_{indice}"
                grupos.append(grupo)
                rodar(
                    admin,
                    base,
                    dsn,
                    particoes,
                    grupo,
                    quantidade,
                    modo,
                    entregues=entregues,
                    lote=lote,
                    repeticao=repeticao,
                    comparacao=comparacao,
                )
        elif escala:
            entregues, _, _ = publicar(endereco, nome, perfil)
            for quantidade in QUANTIDADES:
                for modo in ("threads", "processos"):
                    grupo = f"{nome}_{quantidade}_{modo}"
                    grupos.append(grupo)
                    rodar(
                        admin,
                        base,
                        dsn,
                        particoes,
                        grupo,
                        quantidade,
                        modo,
                        entregues=entregues,
                    )
        else:
            grupos.append(nome)
            rodar(admin, base, dsn, particoes, nome, 1, "threads", perfil=perfil)
    finally:
        try:
            if grupos:
                for futuro in admin.delete_consumer_groups(
                    grupos, request_timeout=10
                ).values():
                    futuro.result(timeout=15)
        finally:
            admin.delete_topics([nome], operation_timeout=10)[nome].result(timeout=15)


if __name__ == "__main__":
    principal()
