from datetime import UTC, datetime

from src.consumers.active_users.consultar_atividade import consultar_atividade
from src.consumers.active_users.persistencia import gravar_lote


def test_consulta_conta_sessoes_e_usuarios_dentro_dos_limites(conexao):
    def horario(minuto, segundo=0):
        return datetime(2026, 12, 1, 12, minuto, segundo, tzinfo=UTC)

    gravar_lote(
        conexao,
        [
            {"session_id": sessao, "user_id": usuario, "ultima_atividade": instante}
            for sessao, usuario, instante in [
                ("s1", "u1", horario(5)),
                ("s2", "u1", horario(10)),
                ("s3", "u2", horario(4, 59)),
                ("s4", "u3", horario(10, 1)),
            ]
        ],
    )

    assert consultar_atividade(conexao, horario(10)) == (2, 1)
    assert consultar_atividade(conexao, horario(10), 6) == (3, 2)
    assert consultar_atividade(conexao, horario(16)) == (0, 0)
