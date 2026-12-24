SET search_path TO public;

DROP TABLE IF EXISTS sp_auto_exec_queue;
DROP TABLE IF EXISTS sp_advice_log;

CREATE TABLE sp_advice_log (
    id BIGSERIAL PRIMARY KEY,
    owner_user_id BIGINT NOT NULL,
    store_id BIGINT NOT NULL,
    run_date DATE NOT NULL,
    run_kind TEXT NOT NULL,
    obj_type TEXT NOT NULL,
    obj_key TEXT NOT NULL,
    rule_no TEXT NOT NULL,
    old_value TEXT,
    new_value TEXT,
    metric_snap JSONB,
    status TEXT NOT NULL DEFAULT 'pending',
    executed_at TIMESTAMPTZ,
    ad_channel TEXT,
    campaign_id TEXT,
    asin TEXT
);

CREATE TABLE sp_auto_exec_queue (
    id BIGSERIAL PRIMARY KEY,
    owner_user_id BIGINT NOT NULL,
    store_id INT NOT NULL,
    advice_id BIGINT,
    profile_id BIGINT NOT NULL,
    action_type TEXT NOT NULL,
    payload JSONB NOT NULL,
    status TEXT NOT NULL DEFAULT 'pending',
    attempt INT NOT NULL DEFAULT 0,
    api_summary TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    executed_at TIMESTAMPTZ,
    trigger_source TEXT NOT NULL DEFAULT 'auto'
);

CREATE INDEX idx_auto_exec_status ON sp_auto_exec_queue (status);
CREATE INDEX idx_auto_exec_store ON sp_auto_exec_queue (store_id);
CREATE INDEX idx_auto_exec_advice ON sp_auto_exec_queue (advice_id);
