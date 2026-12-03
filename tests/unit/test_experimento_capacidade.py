from unittest.mock import Mock

from confluent_kafka import ConsumerGroupState, TopicPartition

from scripts.experimento_capacidade import atribuicoes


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
