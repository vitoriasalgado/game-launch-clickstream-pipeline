from psycopg import Connection
from psycopg.pq import TransactionStatus


def gravar_lote(conexao: Connection, eventos: list[dict]) -> int:
    if (
        not conexao.autocommit
        or conexao.info.transaction_status != TransactionStatus.IDLE
    ):
        raise ValueError("Use autocommit=True e nenhuma transacao externa em curso")

    with conexao.transaction(), conexao.cursor() as cursor:
        for evento in sorted(eventos, key=lambda item: item["session_id"]):
            cursor.execute(
                "INSERT INTO sessoes_ativas (session_id, user_id, ultima_atividade) "
                "VALUES (%s, %s, %s) ON CONFLICT (session_id) DO UPDATE "
                "SET ultima_atividade = GREATEST("
                "sessoes_ativas.ultima_atividade, EXCLUDED.ultima_atividade) "
                "WHERE sessoes_ativas.user_id = EXCLUDED.user_id RETURNING session_id",
                (evento["session_id"], evento["user_id"], evento["ultima_atividade"]),
            )
            if cursor.fetchone() is None:
                raise ValueError("Sessao ja associada a outro usuario")
    return len(eventos)
