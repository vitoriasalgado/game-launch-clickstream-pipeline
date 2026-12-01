import datetime

from src.common.eventos import ler_evento


def preparar_evento(conteudo: bytes) -> dict:
    evento = ler_evento(conteudo)
    return {
        "session_id": evento["session_id"],
        "user_id": evento["user_id"],
        "ultima_atividade": evento["occurred_at"],
    }


def calcular_inicio_atividade(
    instante: datetime.datetime, janela_minutos: int = 5
) -> datetime.datetime:
    intervalo = datetime.timedelta(minutes=janela_minutos)
    return instante - intervalo
