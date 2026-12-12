CREATE TABLE IF NOT EXISTS transaction_window_metrics (
    window_start TIMESTAMPTZ NOT NULL,
    region TEXT NOT NULL,
    transaction_count BIGINT NOT NULL,
    total_amount NUMERIC(18, 2) NOT NULL,
    avg_amount NUMERIC(18, 2) NOT NULL,
    PRIMARY KEY (window_start, region)
);

CREATE TABLE IF NOT EXISTS transaction_velocity_alerts (
    account_id TEXT NOT NULL,
    window_start TIMESTAMPTZ NOT NULL,
    window_end TIMESTAMPTZ NOT NULL,
    window_count BIGINT NOT NULL,
    window_average NUMERIC(18, 2) NOT NULL,
    PRIMARY KEY (account_id, window_start)
);

CREATE TABLE IF NOT EXISTS user_session_metrics (
    account_id TEXT NOT NULL,
    session_id TEXT NOT NULL,
    session_start TIMESTAMPTZ NOT NULL,
    event_count BIGINT NOT NULL,
    gap_ms BIGINT NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (account_id, session_id)
);
