SELECT count(*) AS sessoes_ativas,
       count(DISTINCT user_id) AS usuarios_ativos
FROM sessoes_ativas
WHERE ultima_atividade BETWEEN %(inicio)s AND %(instante)s;
