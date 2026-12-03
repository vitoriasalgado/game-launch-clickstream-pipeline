import json
from datetime import datetime, timedelta
from uuid import UUID

TIPOS_EVENTOS = [
    "game_page_view",
    "trailer_play",
    "wishlist_added",
    "edition_compared",
    "preorder_checkout_started",
    "preorder_completed",
]


PAGINAS_POR_TIPO = {
    "game_page_view": "game-detail",
    "trailer_play": "game-detail",
    "wishlist_added": "game-detail",
    "edition_compared": "editions",
    "preorder_checkout_started": "checkout",
    "preorder_completed": "checkout",
}


class EventoInvalido(ValueError):
    pass


class EventoNaoObjeto(TypeError):
    pass


def ler_evento(conteudo: bytes) -> dict:
    try:
        evento = json.loads(conteudo)
    except (TypeError, ValueError) as erro:
        raise EventoInvalido("Mensagem deve conter JSON valido") from erro
    if not isinstance(evento, dict):
        raise EventoNaoObjeto("Evento deve ser um objeto JSON")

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
            raise EventoInvalido(f"Campo obrigatorio invalido: {campo}")
    if evento["event_type"] not in TIPOS_EVENTOS:
        raise EventoInvalido("Tipo de evento invalido")
    if evento["source"] != "synthetic-generator":
        raise EventoInvalido("Origem deve ser synthetic-generator")
    try:
        identificador = str(UUID(evento["event_id"]))
    except ValueError as erro:
        raise EventoInvalido("event_id deve ser UUID") from erro
    try:
        instante = datetime.fromisoformat(evento["occurred_at"])
    except ValueError as erro:
        raise EventoInvalido("occurred_at deve ser um horario ISO 8601") from erro
    if instante.utcoffset() != timedelta(0):
        raise EventoInvalido("occurred_at deve informar UTC")
    pagina = evento.get("page", "pagina_nao_informada")
    if not isinstance(pagina, str) or not pagina.strip():
        raise EventoInvalido("page deve ser um texto nao vazio quando informado")
    evento["event_id"] = identificador
    evento["occurred_at"] = instante
    evento["page"] = pagina
    return evento
