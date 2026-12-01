from datetime import datetime

from src.common.eventos import ler_evento


def calcular_inicio_janela(instante: datetime) -> datetime:
    return instante.replace(second=0, microsecond=0)


def preparar_evento(conteudo: bytes) -> dict:
    evento = ler_evento(conteudo)
    return {
        "event_id": evento["event_id"],
        "occurred_at": evento["occurred_at"],
        "inicio_janela": calcular_inicio_janela(evento["occurred_at"]),
        "campaign_id": evento["campaign_id"],
        "page": evento["page"],
        "event_type": evento["event_type"],
    }
