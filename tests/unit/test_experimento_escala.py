import pytest

from scripts.experimento_escala import contar_ociosos


def test_identifica_consumer_sem_particao():
    assert contar_ociosos([[0, 1], [2, 3], [4, 5]]) == 0
    assert contar_ociosos([[i] for i in range(6)] + [[]]) == 1


@pytest.mark.parametrize(
    "atribuicoes", [[[0, 1], [2, 3, 4]], [[0, 1, 2], [2, 3, 4, 5]]]
)
def test_recusa_atribuicao_incompleta_ou_sobreposta(atribuicoes):
    with pytest.raises(ValueError):
        contar_ociosos(atribuicoes)
