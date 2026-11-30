from collections import Counter

from psycopg import Connection
from psycopg.pq import TransactionStatus


def gravar_lote(conexao: Connection, eventos: list[dict]) -> int:
    contagens = Counter()
    if (
        not conexao.autocommit
        or conexao.info.transaction_status != TransactionStatus.IDLE
    ):
        raise ValueError("Use autocommit=True e nenhuma transacao externa em curso")

    with conexao.transaction(), conexao.cursor() as cursor:
        for evento in sorted(eventos, key=lambda item: item["event_id"]):
            cursor.execute(
                "INSERT INTO eventos_contabilizados_campanha (event_id) "
                "VALUES (%s) ON CONFLICT (event_id) DO NOTHING RETURNING event_id",
                (evento["event_id"],),
            )
            if cursor.fetchone() is not None:
                chave = (
                    evento["inicio_janela"],
                    evento["campaign_id"],
                    evento["page"],
                    evento["event_type"],
                )
                contagens[chave] += 1

        for chave, quantidade in sorted(contagens.items()):
            cursor.execute(
                "INSERT INTO metricas_campanha "
                "(inicio_janela, campaign_id, page, event_type, quantidade) "
                "VALUES (%s, %s, %s, %s, %s) "
                "ON CONFLICT (inicio_janela, campaign_id, page, event_type) "
                "DO UPDATE SET quantidade = metricas_campanha.quantidade "
                "+ EXCLUDED.quantidade",
                (*chave, quantidade),
            )

    return sum(contagens.values())
