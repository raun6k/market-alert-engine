-- Times are Unix nanoseconds: RFC 3339 text with trimmed fractions sorts wrong.

CREATE TABLE rules (
    rule_id    TEXT PRIMARY KEY,
    user_id    TEXT NOT NULL,
    name       TEXT NOT NULL,
    kind       TEXT NOT NULL,
    condition  TEXT NOT NULL,
    created_at INTEGER NOT NULL
) STRICT;
CREATE INDEX rules_by_user ON rules (user_id, created_at, rule_id);

CREATE TABLE rule_symbols (
    rule_id  TEXT NOT NULL REFERENCES rules (rule_id) ON DELETE CASCADE,
    symbol   TEXT NOT NULL,
    position INTEGER NOT NULL,
    PRIMARY KEY (rule_id, symbol)
) STRICT, WITHOUT ROWID;

CREATE TABLE rule_symbol_state (
    rule_id           TEXT NOT NULL REFERENCES rules (rule_id) ON DELETE CASCADE,
    symbol            TEXT NOT NULL,
    is_firing         INTEGER NOT NULL,
    last_triggered_at INTEGER,
    last_candle       TEXT,
    PRIMARY KEY (rule_id, symbol)
) STRICT, WITHOUT ROWID;

-- No foreign key to rules: alerts outlive the rule that raised them.
CREATE TABLE alerts (
    alert_id      TEXT PRIMARY KEY,
    user_id       TEXT NOT NULL,
    rule_id       TEXT NOT NULL,
    symbol        TEXT NOT NULL,
    triggered_at  INTEGER NOT NULL,
    detected_at   INTEGER NOT NULL,
    trigger_values TEXT NOT NULL
) STRICT;
CREATE INDEX alerts_by_user ON alerts (user_id, detected_at, alert_id);
CREATE INDEX alerts_by_detection ON alerts (detected_at);

CREATE TABLE symbol_state (
    symbol       TEXT PRIMARY KEY,
    seq          INTEGER NOT NULL,
    last_at      INTEGER NOT NULL,
    price        REAL NOT NULL,
    open_candles TEXT NOT NULL
) STRICT;

CREATE TABLE candles (
    symbol   TEXT NOT NULL,
    interval TEXT NOT NULL,
    start    INTEGER NOT NULL,
    close    REAL NOT NULL,
    PRIMARY KEY (symbol, interval, start)
) STRICT, WITHOUT ROWID;

CREATE TABLE api_cache (
    endpoint   TEXT NOT NULL,
    symbol     TEXT NOT NULL,
    params     TEXT NOT NULL,
    body       BLOB NOT NULL,
    fetched_at INTEGER NOT NULL,
    PRIMARY KEY (endpoint, symbol, params)
) STRICT, WITHOUT ROWID;
