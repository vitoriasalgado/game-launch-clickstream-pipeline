import json
from datetime import UTC, datetime

import pytest

from src.consumers.campaign_metrics.agregacao import (
    calcular_inicio_janela,
    preparar_evento,
)
from src.producer.publish_example import criar_evento


@pytest.mark.parametrize(
    "instante",
    [
        datetime(2026, 11, 19, 12, 3, 47, 123456, tzinfo=UTC),
        datetime(2026, 11, 19, 12, 3, tzinfo=UTC),
        datetime(2026, 11, 19, 23, 59, 59, 999999, tzinfo=UTC),
    ],
)
def test_inicio_preserva_minuto_data_e_fuso(instante):
    resultado = calcular_inicio_janela(instante)
    assert (
        resultado.year,
        resultado.month,
        resultado.day,
        resultado.hour,
        resultado.minute,
        resultado.tzinfo,
    ) == (
        instante.year,
        instante.month,
        instante.day,
        instante.hour,
        instante.minute,
        instante.tzinfo,
    )
    assert resultado.second == 0
    assert resultado.microsecond == 0


def test_prepara_dimensoes_do_evento():
    evento = criar_evento("edition_compared")
    evento["occurred_at"] = "2026-11-19T12:03:47.123456Z"
    preparado = preparar_evento(json.dumps(evento).encode())
    assert preparado == {
        "event_id": evento["event_id"],
        "occurred_at": datetime(2026, 11, 19, 12, 3, 47, 123456, tzinfo=UTC),
        "inicio_janela": datetime(2026, 11, 19, 12, 3, tzinfo=UTC),
        "campaign_id": evento["campaign_id"],
        "page": "editions",
        "event_type": "edition_compared",
    }


def test_evento_antigo_sem_pagina():
    evento = criar_evento()
    del evento["page"]
    assert (
        preparar_evento(json.dumps(evento).encode())["page"] == "pagina_nao_informada"
    )


@pytest.mark.parametrize(
    "campo",
    [
        "event_id",
        "event_type",
        "occurred_at",
        "user_id",
        "session_id",
        "campaign_id",
        "source",
    ],
)
def test_rejeita_campo_obrigatorio_ausente(campo):
    evento = criar_evento()
    del evento[campo]
    with pytest.raises(ValueError):
        preparar_evento(json.dumps(evento).encode())


@pytest.mark.parametrize(
    ("campo", "valor"),
    [
        ("event_id", "invalido"),
        ("event_type", "invalido"),
        ("occurred_at", "2026-11-19T12:03:00"),
        ("occurred_at", "2026-11-19T12:03:00-03:00"),
        ("occurred_at", "invalido"),
        ("campaign_id", " "),
        ("session_id", None),
        ("user_id", 10),
        ("source", "outra-origem"),
        ("page", None),
        ("page", ""),
    ],
)
def test_rejeita_contrato_invalido(campo, valor):
    evento = criar_evento()
    evento[campo] = valor
    with pytest.raises(ValueError):
        preparar_evento(json.dumps(evento).encode())


@pytest.mark.parametrize(
    ("conteudo", "erro"),
    [
        (b"nao-json", ValueError),
        (b"[]", TypeError),
        (b"null", TypeError),
        (bytes([255]), ValueError),
        (None, ValueError),
    ],
)
def test_rejeita_conteudo_invalido(conteudo, erro):
    with pytest.raises(erro):
        preparar_evento(conteudo)
