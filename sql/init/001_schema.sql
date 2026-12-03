CREATE TABLE IF NOT EXISTS eventos_contabilizados_campanha (
    event_id UUID PRIMARY KEY
);

CREATE TABLE IF NOT EXISTS metricas_campanha (
    inicio_janela TIMESTAMPTZ NOT NULL,
    campaign_id TEXT NOT NULL,
    page TEXT NOT NULL,
    event_type TEXT NOT NULL,
    quantidade BIGINT NOT NULL CHECK (quantidade > 0),
    PRIMARY KEY (inicio_janela, campaign_id, page, event_type)
);

CREATE TABLE IF NOT EXISTS sessoes_ativas (
    session_id TEXT PRIMARY KEY,
    user_id TEXT NOT NULL,
    ultima_atividade TIMESTAMPTZ NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_sessoes_ativas_ultima_atividade
    ON sessoes_ativas (ultima_atividade);
