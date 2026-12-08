-- 012: durable order submission intents.
--
-- Written after the client order ID is generated and before the adapter is
-- called, so a crash or an ambiguous transport failure leaves enough evidence
-- to resolve the submission after restart without a blind retry.  This is a
-- separate lifecycle from orders: PENDING in the orders table is a platform
-- order state, not a submission state.
--
-- Decimals are stored as text, enums by value, booleans as integers, matching
-- the positions and orders tables.  Instrument identity includes
-- quote_currency so instruments that share a symbol cannot collide.

CREATE TABLE IF NOT EXISTS order_submission_intents (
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
    multiplier          INTEGER,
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

-- Recovery reads only unresolved rows; keep that lookup cheap.
CREATE INDEX IF NOT EXISTS idx_order_submission_intents_state
ON order_submission_intents(state);
