SELECT schemaname AS esquema,
       relname AS tabela,
       n_live_tup AS linhas_estimadas,
       pg_size_pretty(pg_total_relation_size(relid)) AS tamanho_total
FROM pg_stat_user_tables
WHERE relname IN (
    'eventos_contabilizados_campanha', 'metricas_campanha', 'sessoes_ativas'
)
ORDER BY pg_total_relation_size(relid) DESC;
