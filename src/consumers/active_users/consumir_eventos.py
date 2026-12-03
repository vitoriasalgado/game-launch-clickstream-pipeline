from confluent_kafka import Consumer, Producer
from psycopg import Connection

from src.consumers import consumo_em_lotes
from src.consumers.active_users.atividade import preparar_evento
from src.consumers.active_users.persistencia import gravar_lote

GRUPO = "active-users"


def executar_consumo(
    consumer: Consumer,
    conexao: Connection,
    nome_topico: str,
    tamanho_lote: int,
    espera_lote_s: float,
    *,
    grupo: str = GRUPO,
    produtor_dlq: Producer | None = None,
    nome_topico_dlq: str | None = None,
) -> None:
    consumo_em_lotes.executar_consumo(
        consumer,
        conexao,
        nome_topico,
        tamanho_lote,
        espera_lote_s,
        grupo=grupo,
        preparar_evento=preparar_evento,
        gravar_lote=gravar_lote,
        produtor_dlq=produtor_dlq,
        nome_topico_dlq=nome_topico_dlq,
        campo_instante="ultima_atividade",
    )


def principal() -> None:
    consumo_em_lotes.iniciar_consumo(
        grupo=GRUPO,
        prefixo_env="ACTIVE_USERS",
        executar=executar_consumo,
        mensagem_interrupcao="Consumo de atividade interrompido.",
    )


if __name__ == "__main__":
    principal()
