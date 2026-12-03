from collections import Counter
from unittest.mock import Mock

from confluent_kafka import ConsumerGroupState, TopicPartition

from scripts import experimento_capacidade as experimento
from scripts.experimento_capacidade import (
    ConsumerContencao,
    atribuicoes,
    rodadas_contencao,
)


def test_atribuicoes_confirma_grupo_estavel_e_membro_sem_particao():
    grupo = Mock(state=ConsumerGroupState.PREPARING_REBALANCING, members=[])
    resultado = Mock()
    resultado.result.return_value = grupo
    admin = Mock()
    admin.describe_consumer_groups.return_value = {"grupo": resultado}
    assert atribuicoes(admin, "grupo", 7) is None

    grupo.state = ConsumerGroupState.STABLE
    for indice in range(7):
        membro = Mock(client_id=f"consumidor-{indice}")
        membro.assignment.topic_partitions = (
            [TopicPartition("topico", indice)] if indice < 6 else []
        )
        grupo.members.append(membro)

    distribuicao, ociosos = atribuicoes(admin, "grupo", 7)
    assert distribuicao["consumidor-6"] == []
    assert ociosos == 1


def test_agenda_repete_condicoes_e_alterna_ordem():
    agenda = list(rodadas_contencao())
    condicoes = Counter(
        (comparacao, quantidade, modo, lote)
        for comparacao, _, quantidade, modo, lote in agenda
    )
    assert len(agenda) == 27
    assert set(condicoes.values()) == {3}
    assert {
        (quantidade, modo)
        for comparacao, _, quantidade, modo, _ in agenda
        if comparacao == "escala"
    } == {
        (quantidade, modo)
        for quantidade in (3, 6, 7)
        for modo in ("threads", "processos")
    }
    assert {
        (quantidade, modo, lote)
        for comparacao, _, quantidade, modo, lote in agenda
        if comparacao == "lotes"
    } == {(6, "threads", lote) for lote in (100, 500, 1000)}
    for quantidade in (3, 6, 7):
        modos = [
            modo
            for comparacao, _, membros, modo, _ in agenda
            if comparacao == "escala" and membros == quantidade
        ]
        assert modos[0] != modos[2]
        assert modos[2] != modos[4]
    assert [agenda[i][:4] for i in (0, 9, 18)] == [
        ("escala", 1, 3, "threads"),
        ("escala", 2, 6, "threads"),
        ("escala", 3, 7, "threads"),
    ]


def test_consumer_registra_sql_e_commit_bem_sucedidos(monkeypatch):
    kafka = Mock()
    monkeypatch.setattr(experimento, "Consumer", lambda config: kafka)
    monkeypatch.setattr(experimento, "gravar_lote", lambda conexao, eventos: 2)
    monkeypatch.setattr(
        experimento, "time", Mock(monotonic=Mock(side_effect=[3.0, 5.0]))
    )
    consumer = ConsumerContencao({"group.id": "ensaio", "client.id": "c1"}, Mock(), 1.0)
    assert consumer.gravar_lote(Mock(), [{}, {}]) == 2
    assert consumer.ultimo_sql_s == 2.0
    assert consumer.ultimo_commit_s is None
    assert consumer.gravados == 2

    kafka.commit.return_value = [Mock(error="erro")]
    consumer.commit(offsets=[TopicPartition("topico", 0, 2)], asynchronous=False)
    assert consumer.ultimo_commit_s is None
    kafka.commit.return_value = [Mock(error=None)]
    consumer.commit(offsets=[TopicPartition("topico", 0, 2)], asynchronous=False)
    assert consumer.ultimo_commit_s == 4.0


def test_amostra_postgres_filtra_application_name_e_registra_bloqueador(monkeypatch):
    banco = Mock()
    banco.execute.return_value = [(41, "active", "Lock", "transactionid", [42])]
    registrar = Mock()
    monkeypatch.setattr(experimento, "registrar", registrar)
    experimento.amostrar_postgres(banco, "grupo_da_rodada", 0)

    consulta, parametros = banco.execute.call_args.args
    assert "WHERE application_name = %s" in consulta
    assert "pg_blocking_pids(pid)" in consulta
    assert parametros == ("grupo_da_rodada",)
    amostra = registrar.call_args.kwargs
    assert amostra["grupo"] == "grupo_da_rodada"
    assert amostra["sessoes"][0]["bloqueadores"] == [42]
