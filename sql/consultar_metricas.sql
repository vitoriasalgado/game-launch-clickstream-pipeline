SELECT inicio_janela AT TIME ZONE 'UTC' AS inicio_janela_utc,
       campaign_id, page, event_type, quantidade
FROM metricas_campanha
ORDER BY inicio_janela, campaign_id, page, event_type;

SELECT count(*) AS eventos_contabilizados
FROM eventos_contabilizados_campanha;
