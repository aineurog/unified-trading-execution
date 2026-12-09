-- 013: store the instrument multiplier as exact text.
--
-- The UTE multiplier changed from ``int`` to ``Decimal`` so venues with a
-- fractional contract size (for example a Gate perpetual whose ``ctVal`` is
-- 0.0001) map exactly instead of being skipped. SQLite has no ALTER COLUMN,
-- and an INTEGER affinity column coerces stored numeric text to a lossy REAL,
-- so every table carrying a multiplier column is rebuilt with TEXT affinity.
-- The existing integral values convert losslessly, matching how ``strike`` is
-- already stored.
--
-- Tables rebuilt here mirror their post-012 shape, including columns appended
-- by migrations 005, 006, 009, and 010. Indexes dropped with their table are
-- recreated after each rename. There are no foreign keys or triggers on these
-- tables, so the drop/rename sequence is safe.

CREATE TABLE positions_013 (
    symbol              TEXT NOT NULL,
    quote_currency      TEXT,
    asset_class         TEXT NOT NULL,
    exchange            TEXT,
    currency            TEXT,
    expiry              TEXT,
    strike              TEXT,
    option_right        TEXT,
    multiplier          TEXT,
    platform_symbol     TEXT,
    position_id         TEXT NOT NULL,
    quantity            TEXT NOT NULL,
    average_entry_price TEXT NOT NULL,
    updated_at          TEXT NOT NULL,
    opened_at           TEXT,
    PRIMARY KEY (symbol, quote_currency, asset_class, position_id)
);
INSERT INTO positions_013
    (symbol, quote_currency, asset_class, exchange, currency, expiry, strike,
     option_right, multiplier, platform_symbol, position_id, quantity,
     average_entry_price, updated_at, opened_at)
SELECT
    symbol, quote_currency, asset_class, exchange, currency, expiry, strike,
    option_right, CAST(multiplier AS TEXT), platform_symbol, position_id,
    quantity, average_entry_price, updated_at, opened_at
FROM positions;
DROP TABLE positions;
ALTER TABLE positions_013 RENAME TO positions;

CREATE TABLE orders_013 (
    client_order_id     TEXT PRIMARY KEY,
    symbol              TEXT NOT NULL,
    quote_currency      TEXT,
    asset_class         TEXT NOT NULL,
    exchange            TEXT,
    currency            TEXT,
    expiry              TEXT,
    strike              TEXT,
    option_right        TEXT,
    multiplier          TEXT,
    platform_symbol     TEXT,
    order_type          TEXT NOT NULL,
    side                TEXT NOT NULL,
    quantity            TEXT NOT NULL,
    time_in_force       TEXT NOT NULL,
    price               TEXT,
    stop_price          TEXT,
    reduce_only         INTEGER NOT NULL,
    client_tag          TEXT,
    take_profit_trigger TEXT,
    take_profit_limit   TEXT,
    stop_loss_trigger   TEXT,
    stop_loss_limit     TEXT,
    platform_order_id   TEXT,
    status              TEXT NOT NULL,
    filled_quantity     TEXT NOT NULL,
    average_fill_price  TEXT,
    correlation_id      TEXT NOT NULL,
    created_at          TEXT NOT NULL,
    updated_at          TEXT NOT NULL,
    expire_at           TEXT
);
INSERT INTO orders_013
    (client_order_id, symbol, quote_currency, asset_class, exchange, currency,
     expiry, strike, option_right, multiplier, platform_symbol, order_type,
     side, quantity, time_in_force, price, stop_price, reduce_only, client_tag,
     take_profit_trigger, take_profit_limit, stop_loss_trigger,
     stop_loss_limit, platform_order_id, status, filled_quantity,
     average_fill_price, correlation_id, created_at, updated_at, expire_at)
SELECT
    client_order_id, symbol, quote_currency, asset_class, exchange, currency,
    expiry, strike, option_right, CAST(multiplier AS TEXT), platform_symbol,
    order_type, side, quantity, time_in_force, price, stop_price, reduce_only,
    client_tag, take_profit_trigger, take_profit_limit, stop_loss_trigger,
    stop_loss_limit, platform_order_id, status, filled_quantity,
    average_fill_price, correlation_id, created_at, updated_at, expire_at
FROM orders;
DROP TABLE orders;
ALTER TABLE orders_013 RENAME TO orders;
CREATE INDEX IF NOT EXISTS idx_orders_created_at ON orders(created_at);
CREATE INDEX IF NOT EXISTS idx_orders_symbol ON orders(symbol);
CREATE INDEX IF NOT EXISTS idx_orders_asset_class ON orders(asset_class);

CREATE TABLE fills_013 (
    client_order_id     TEXT NOT NULL,
    platform_fill_id    TEXT NOT NULL,
    symbol              TEXT NOT NULL,
    quote_currency      TEXT,
    asset_class         TEXT NOT NULL,
    exchange            TEXT,
    currency            TEXT,
    expiry              TEXT,
    strike              TEXT,
    option_right        TEXT,
    multiplier          TEXT,
    platform_symbol     TEXT,
    fill_quantity       TEXT NOT NULL,
    fill_price          TEXT NOT NULL,
    fill_timestamp      TEXT NOT NULL,
    fee_currency        TEXT,
    fee_amount          TEXT,
    correlation_id      TEXT NOT NULL,
    position_id         TEXT,
    reason              TEXT,
    entry               TEXT
);
INSERT INTO fills_013
    (client_order_id, platform_fill_id, symbol, quote_currency, asset_class,
     exchange, currency, expiry, strike, option_right, multiplier,
     platform_symbol, fill_quantity, fill_price, fill_timestamp, fee_currency,
     fee_amount, correlation_id, position_id, reason, entry)
SELECT
    client_order_id, platform_fill_id, symbol, quote_currency, asset_class,
    exchange, currency, expiry, strike, option_right,
    CAST(multiplier AS TEXT), platform_symbol, fill_quantity, fill_price,
    fill_timestamp, fee_currency, fee_amount, correlation_id, position_id,
    reason, entry
FROM fills;
DROP TABLE fills;
ALTER TABLE fills_013 RENAME TO fills;
CREATE INDEX IF NOT EXISTS idx_fills_fill_timestamp ON fills(fill_timestamp);
CREATE INDEX IF NOT EXISTS idx_fills_symbol ON fills(symbol);
CREATE INDEX IF NOT EXISTS idx_fills_client_order_id ON fills(client_order_id);
CREATE INDEX IF NOT EXISTS idx_fills_asset_class ON fills(asset_class);
CREATE UNIQUE INDEX IF NOT EXISTS idx_fills_platform_fill_id
    ON fills(platform_fill_id);

CREATE TABLE order_history_013 (
    id                  INTEGER PRIMARY KEY AUTOINCREMENT,
    client_order_id     TEXT NOT NULL,
    symbol              TEXT NOT NULL,
    quote_currency      TEXT,
    asset_class         TEXT NOT NULL,
    exchange            TEXT,
    currency            TEXT,
    expiry              TEXT,
    strike              TEXT,
    option_right        TEXT,
    multiplier          TEXT,
    platform_symbol     TEXT,
    order_type          TEXT NOT NULL,
    side                TEXT NOT NULL,
    quantity            TEXT NOT NULL,
    time_in_force       TEXT NOT NULL,
    price               TEXT,
    stop_price          TEXT,
    reduce_only         INTEGER NOT NULL,
    client_tag          TEXT,
    take_profit_trigger TEXT,
    take_profit_limit   TEXT,
    stop_loss_trigger   TEXT,
    stop_loss_limit     TEXT,
    platform_order_id   TEXT,
    status              TEXT NOT NULL,
    filled_quantity     TEXT NOT NULL,
    average_fill_price  TEXT,
    correlation_id      TEXT NOT NULL,
    created_at          TEXT NOT NULL,
    updated_at          TEXT NOT NULL,
    recorded_at         TEXT NOT NULL,
    expire_at           TEXT
);
INSERT INTO order_history_013
    (id, client_order_id, symbol, quote_currency, asset_class, exchange,
     currency, expiry, strike, option_right, multiplier, platform_symbol,
     order_type, side, quantity, time_in_force, price, stop_price, reduce_only,
     client_tag, take_profit_trigger, take_profit_limit, stop_loss_trigger,
     stop_loss_limit, platform_order_id, status, filled_quantity,
     average_fill_price, correlation_id, created_at, updated_at, recorded_at,
     expire_at)
SELECT
    id, client_order_id, symbol, quote_currency, asset_class, exchange,
    currency, expiry, strike, option_right, CAST(multiplier AS TEXT),
    platform_symbol, order_type, side, quantity, time_in_force, price,
    stop_price, reduce_only, client_tag, take_profit_trigger,
    take_profit_limit, stop_loss_trigger, stop_loss_limit, platform_order_id,
    status, filled_quantity, average_fill_price, correlation_id, created_at,
    updated_at, recorded_at, expire_at
FROM order_history;
DROP TABLE order_history;
ALTER TABLE order_history_013 RENAME TO order_history;
CREATE INDEX IF NOT EXISTS idx_order_history_client_order_id
    ON order_history(client_order_id);
CREATE INDEX IF NOT EXISTS idx_order_history_recorded_at
    ON order_history(recorded_at);

CREATE TABLE halt_events_013 (
    event_id        TEXT PRIMARY KEY,
    timestamp       TEXT NOT NULL,
    adapter_name    TEXT NOT NULL,
    account_id      TEXT NOT NULL,
    correlation_id  TEXT,
    action          TEXT NOT NULL,
    scope           TEXT NOT NULL,
    symbol          TEXT,
    asset_class     TEXT,
    reason          TEXT NOT NULL,
    detail          TEXT NOT NULL,
    cleared_by      TEXT,
    quote_currency  TEXT,
    exchange        TEXT,
    currency        TEXT,
    expiry          TEXT,
    strike          TEXT,
    option_right    TEXT,
    multiplier      TEXT,
    platform_symbol TEXT
);
INSERT INTO halt_events_013
    (event_id, timestamp, adapter_name, account_id, correlation_id, action,
     scope, symbol, asset_class, reason, detail, cleared_by, quote_currency,
     exchange, currency, expiry, strike, option_right, multiplier,
     platform_symbol)
SELECT
    event_id, timestamp, adapter_name, account_id, correlation_id, action,
    scope, symbol, asset_class, reason, detail, cleared_by, quote_currency,
    exchange, currency, expiry, strike, option_right,
    CAST(multiplier AS TEXT), platform_symbol
FROM halt_events;
DROP TABLE halt_events;
ALTER TABLE halt_events_013 RENAME TO halt_events;
CREATE INDEX IF NOT EXISTS idx_halt_events_timestamp
    ON halt_events(timestamp);

CREATE TABLE halts_013 (
    scope            TEXT NOT NULL,
    symbol           TEXT NOT NULL DEFAULT '',
    quote_currency   TEXT,
    asset_class      TEXT NOT NULL DEFAULT '',
    exchange         TEXT,
    currency         TEXT,
    expiry           TEXT,
    strike           TEXT,
    option_right     TEXT,
    multiplier       TEXT,
    platform_symbol  TEXT,
    reason           TEXT NOT NULL,
    detail           TEXT NOT NULL,
    entered_at       TEXT NOT NULL,
    PRIMARY KEY (scope, symbol, quote_currency, asset_class)
);
INSERT INTO halts_013
    (scope, symbol, quote_currency, asset_class, exchange, currency, expiry,
     strike, option_right, multiplier, platform_symbol, reason, detail,
     entered_at)
SELECT
    scope, symbol, quote_currency, asset_class, exchange, currency, expiry,
    strike, option_right, CAST(multiplier AS TEXT), platform_symbol, reason,
    detail, entered_at
FROM halts;
DROP TABLE halts;
ALTER TABLE halts_013 RENAME TO halts;

CREATE TABLE trailing_states_013 (
    trailing_id              TEXT PRIMARY KEY,
    symbol                   TEXT NOT NULL,
    quote_currency           TEXT,
    asset_class              TEXT NOT NULL,
    exchange                 TEXT,
    currency                 TEXT,
    expiry                   TEXT,
    strike                   TEXT,
    option_right             TEXT,
    multiplier               TEXT,
    platform_symbol          TEXT,
    position_id              TEXT NOT NULL,
    position_opened_at       TEXT,
    side                     TEXT NOT NULL,
    mode                     TEXT NOT NULL,
    routing_reason           TEXT,
    phase                    TEXT NOT NULL,
    offset_type              TEXT NOT NULL,
    "offset"                 TEXT NOT NULL,
    basis                    TEXT,
    resolved_basis           TEXT,
    protection_trigger_basis TEXT,
    activation               TEXT NOT NULL,
    activation_price         TEXT,
    activation_profit_percent TEXT,
    initial_stop_type        TEXT,
    initial_stop_value       TEXT,
    take_profit_type         TEXT,
    take_profit_value        TEXT,
    step                     TEXT,
    atr_period               INTEGER,
    atr_timeframe            TEXT,
    atr_value                TEXT,
    atr_as_of                TEXT,
    entry_price              TEXT NOT NULL,
    quantity                 TEXT NOT NULL,
    current_stop             TEXT,
    current_take_profit      TEXT,
    stop_owned               INTEGER NOT NULL DEFAULT 0,
    take_profit_owned        INTEGER NOT NULL DEFAULT 0,
    previous_stop_loss       TEXT,
    previous_take_profit     TEXT,
    best_basis               TEXT,
    resolved_activation_price TEXT,
    activated                INTEGER NOT NULL,
    native_id                TEXT,
    last_reprice_at          TEXT,
    reprice_count            INTEGER NOT NULL DEFAULT 0,
    last_error               TEXT,
    failure_count            INTEGER NOT NULL DEFAULT 0,
    created_at               TEXT NOT NULL,
    updated_at               TEXT NOT NULL
);
INSERT INTO trailing_states_013
    (trailing_id, symbol, quote_currency, asset_class, exchange, currency,
     expiry, strike, option_right, multiplier, platform_symbol, position_id,
     position_opened_at, side, mode, routing_reason, phase, offset_type,
     "offset", basis, resolved_basis, protection_trigger_basis, activation,
     activation_price, activation_profit_percent, initial_stop_type,
     initial_stop_value, take_profit_type, take_profit_value, step, atr_period,
     atr_timeframe, atr_value, atr_as_of, entry_price, quantity,
     current_stop, current_take_profit, stop_owned, take_profit_owned,
     previous_stop_loss, previous_take_profit, best_basis,
     resolved_activation_price, activated, native_id, last_reprice_at,
     reprice_count, last_error, failure_count, created_at, updated_at)
SELECT
    trailing_id, symbol, quote_currency, asset_class, exchange, currency,
    expiry, strike, option_right, CAST(multiplier AS TEXT), platform_symbol,
    position_id, position_opened_at, side, mode, routing_reason, phase,
    offset_type, "offset", basis, resolved_basis, protection_trigger_basis,
    activation, activation_price, activation_profit_percent, initial_stop_type,
    initial_stop_value, take_profit_type, take_profit_value, step, atr_period,
    atr_timeframe, atr_value, atr_as_of, entry_price, quantity, current_stop,
    current_take_profit, stop_owned, take_profit_owned, previous_stop_loss,
    previous_take_profit, best_basis, resolved_activation_price, activated,
    native_id, last_reprice_at, reprice_count, last_error, failure_count,
    created_at, updated_at
FROM trailing_states;
DROP TABLE trailing_states;
ALTER TABLE trailing_states_013 RENAME TO trailing_states;
CREATE UNIQUE INDEX IF NOT EXISTS idx_trailing_active_position
ON trailing_states(symbol, quote_currency, asset_class, position_id)
WHERE phase IN ('arming', 'armed', 'triggered', 'degraded');
CREATE INDEX IF NOT EXISTS idx_trailing_states_phase
ON trailing_states(phase);
CREATE INDEX IF NOT EXISTS idx_trailing_states_instrument
ON trailing_states(symbol, quote_currency, asset_class);

CREATE TABLE order_submission_intents_013 (
    client_order_id     TEXT PRIMARY KEY,
    correlation_id      TEXT NOT NULL,
    symbol              TEXT NOT NULL,
    quote_currency      TEXT,
    asset_class         TEXT NOT NULL,
    exchange            TEXT,
    currency            TEXT,
    expiry              TEXT,
    strike              TEXT,
    option_right        TEXT,
    multiplier          TEXT,
    platform_symbol     TEXT,
    order_type          TEXT NOT NULL,
    side                TEXT NOT NULL,
    quantity            TEXT NOT NULL,
    time_in_force       TEXT NOT NULL,
    price               TEXT,
    stop_price          TEXT,
    reduce_only         INTEGER NOT NULL,
    client_tag          TEXT,
    take_profit_trigger TEXT,
    take_profit_limit   TEXT,
    stop_loss_trigger   TEXT,
    stop_loss_limit     TEXT,
    expire_at           TEXT,
    platform_order_id   TEXT,
    venue_namespace     TEXT,
    state               TEXT NOT NULL,
    detail              TEXT,
    submitted_at        TEXT NOT NULL,
    updated_at          TEXT NOT NULL
);
INSERT INTO order_submission_intents_013
    (client_order_id, correlation_id, symbol, quote_currency, asset_class,
     exchange, currency, expiry, strike, option_right, multiplier,
     platform_symbol, order_type, side, quantity, time_in_force, price,
     stop_price, reduce_only, client_tag, take_profit_trigger,
     take_profit_limit, stop_loss_trigger, stop_loss_limit, expire_at,
     platform_order_id, venue_namespace, state, detail, submitted_at,
     updated_at)
SELECT
    client_order_id, correlation_id, symbol, quote_currency, asset_class,
    exchange, currency, expiry, strike, option_right, CAST(multiplier AS TEXT),
    platform_symbol, order_type, side, quantity, time_in_force, price,
    stop_price, reduce_only, client_tag, take_profit_trigger,
    take_profit_limit, stop_loss_trigger, stop_loss_limit, expire_at,
    platform_order_id, venue_namespace, state, detail, submitted_at,
    updated_at
FROM order_submission_intents;
DROP TABLE order_submission_intents;
ALTER TABLE order_submission_intents_013 RENAME TO order_submission_intents;
CREATE INDEX IF NOT EXISTS idx_order_submission_intents_state
ON order_submission_intents(state);
