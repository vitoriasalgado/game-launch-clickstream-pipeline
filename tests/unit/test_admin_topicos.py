import runpy
from pathlib import Path
from unittest.mock import Mock

import yaml
from confluent_kafka import admin


def test_importar_administrador_nao_abre_conexao(monkeypatch):
    monkeypatch.delenv("KAFKA_BOOTSTRAP_SERVERS", raising=False)
    cliente = Mock(side_effect=AssertionError("O import não deve abrir conexão"))
    monkeypatch.setattr(admin, "AdminClient", cliente)

    namespace = runpy.run_path("src/admin/create_topic.py")

    assert callable(namespace["principal"])
    cliente.assert_not_called()


def test_topico_de_rejeicoes_esta_declarado():
    topicos = yaml.safe_load(Path("config/topics.yaml").read_text())["topics"]
    origem = topicos[0]

    assert origem["name"] != origem["dead_letter_topic"]
    assert origem["dead_letter_topic"] in [topico["name"] for topico in topicos[1:]]
