import json
from datetime import datetime, timedelta
from uuid import UUID

from src.producer.publish_example import TIPOS_EVENTOS


def calcular_inicio_janela(instante: datetime) -> datetime:
    return instante.replace(second=0, microsecond=0)


def preparar_evento(conteudo: bytes) -> dict:
    try:
        evento = json.loads(conteudo)
    except (TypeError, ValueError) as erro:
        raise ValueError("Mensagem deve conter JSON valido") from erro
    if not isinstance(evento, dict):
        raise TypeError("Evento deve ser um objeto JSON")

    obrigatorios = (
        "event_id",
        "event_type",
        "occurred_at",
        "user_id",
        "session_id",
        "campaign_id",
        "source",
    )
    for campo in obrigatorios:
        valor = evento.get(campo)
        if not isinstance(valor, str) or not valor.strip():
            raise ValueError(f"Campo obrigatorio invalido: {campo}")
    if evento["event_type"] not in TIPOS_EVENTOS:
        raise ValueError("Tipo de evento invalido")
    if evento["source"] != "synthetic-generator":
        raise ValueError("Origem deve ser synthetic-generator")
    identificador = str(UUID(evento["event_id"]))
    instante = datetime.fromisoformat(evento["occurred_at"])
    if instante.utcoffset() != timedelta(0):
        raise ValueError("occurred_at deve informar UTC")
    pagina = evento.get("page", "pagina_nao_informada")
    if not isinstance(pagina, str) or not pagina.strip():
        raise ValueError("page deve ser um texto nao vazio quando informado")
    return {
        "event_id": identificador,
        "inicio_janela": calcular_inicio_janela(instante),
        "campaign_id": evento["campaign_id"],
        "page": pagina,
        "event_type": evento["event_type"],
    }
