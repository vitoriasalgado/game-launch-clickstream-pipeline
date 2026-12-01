import json
from datetime import UTC, datetime

from src.common.eventos import ler_evento
from src.consumers.active_users.atividade import preparar_evento
from src.producer.publish_example import criar_evento


def test_validacao_preserva_identidade_e_instante_para_os_consumidores():
    evento = criar_evento(usuario_id="usuario_1", sessao_id="sessao_1")
    evento["occurred_at"] = "2026-12-01T12:07:34.123456Z"
    del evento["page"]
    resultado = ler_evento(json.dumps(evento).encode())
    assert resultado["user_id"] == "usuario_1"
    assert resultado["session_id"] == "sessao_1"
    assert resultado["occurred_at"] == datetime(
        2026, 12, 1, 12, 7, 34, 123456, tzinfo=UTC
    )
    assert resultado["page"] == "pagina_nao_informada"


def test_prepara_estado_de_atividade_sem_arredondar_instante():
    evento = criar_evento(usuario_id="usuario_1", sessao_id="sessao_1")
    evento["occurred_at"] = "2026-12-01T12:07:34.123456Z"
    assert preparar_evento(json.dumps(evento).encode()) == {
        "session_id": "sessao_1",
        "user_id": "usuario_1",
        "ultima_atividade": datetime(2026, 12, 1, 12, 7, 34, 123456, tzinfo=UTC),
    }
