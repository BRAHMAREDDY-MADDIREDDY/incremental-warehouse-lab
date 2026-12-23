-- Bronze: immutable event IDs; same logical version must agree on business fields.
CREATE TABLE IF NOT EXISTS bronze_events (
    event_id TEXT PRIMARY KEY NOT NULL,
    order_id TEXT NOT NULL,
    version INTEGER NOT NULL CHECK (version >= 1),
    order_date TEXT NOT NULL,
    status TEXT NOT NULL CHECK (status IN ('pending', 'paid', 'cancelled')),
    amount_cents INTEGER NOT NULL CHECK (amount_cents >= 0)
);
CREATE INDEX IF NOT EXISTS bronze_order_version ON bronze_events(order_id, version DESC);

-- Silver: exactly one latest complete snapshot per order.
CREATE TABLE IF NOT EXISTS silver_orders (
    order_id TEXT PRIMARY KEY NOT NULL,
    version INTEGER NOT NULL CHECK (version >= 1),
    order_date TEXT NOT NULL,
    status TEXT NOT NULL CHECK (status IN ('pending', 'paid', 'cancelled')),
    amount_cents INTEGER NOT NULL CHECK (amount_cents >= 0)
);
CREATE INDEX IF NOT EXISTS silver_by_date ON silver_orders(order_date);

-- Gold: per-business-date, paid-only revenue in integer cents.
CREATE TABLE IF NOT EXISTS gold_daily (
    order_date TEXT PRIMARY KEY NOT NULL,
    total_orders INTEGER NOT NULL CHECK (total_orders > 0),
    paid_orders INTEGER NOT NULL CHECK (paid_orders BETWEEN 0 AND total_orders),
    revenue_cents INTEGER NOT NULL CHECK (revenue_cents >= 0)
);
