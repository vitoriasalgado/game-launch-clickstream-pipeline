import os

import yaml
from confluent_kafka.admin import AdminClient, NewTopic


def principal() -> None:
    bootstrap_servers = os.environ["KAFKA_BOOTSTRAP_SERVERS"]
    with open("config/topics.yaml", encoding="utf-8") as arquivo:
        configuracao = yaml.safe_load(arquivo)

    admin = AdminClient({"bootstrap.servers": bootstrap_servers})
    metadados = admin.list_topics(timeout=10)
    novos_topicos = []
    for topico in configuracao["topics"]:
        nome = topico["name"]
        if nome in metadados.topics:
            print(f"O tópico {nome} já existe.")
            continue
        novos_topicos.append(
            NewTopic(
                topic=nome,
                num_partitions=topico["partitions"],
                replication_factor=topico["replication_factor"],
                config={"retention.ms": str(topico["retention_ms"])},
            )
        )

    if novos_topicos:
        criacoes = admin.create_topics(novos_topicos, request_timeout=10)
        for nome, criacao in criacoes.items():
            criacao.result()
            print(f"Tópico {nome} criado com sucesso.")


if __name__ == "__main__":
    principal()
