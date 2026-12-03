import pytest

from scripts.experimento_backlog import calcular_lag


def test_lag_e_distancia_ate_o_fim_da_particao():
    assert calcular_lag(2100, 2072) == 28
    assert calcular_lag(2100, 2100) == 0


@pytest.mark.parametrize(("fim", "confirmado"), [(2100, -1001), (2100, 2101)])
def test_lag_recusa_offsets_inconsistentes(fim, confirmado):
    with pytest.raises(ValueError):
        calcular_lag(fim, confirmado)
