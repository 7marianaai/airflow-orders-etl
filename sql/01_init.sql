CREATE SCHEMA stg;
CREATE SCHEMA ods;

CREATE TABLE stg.batches (
    batch_id TEXT PRIMARY KEY,
    sha256 TEXT NOT NULL,
    loaded_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    processed_at TIMESTAMPTZ
);

CREATE TABLE stg.orders (
    batch_id TEXT NOT NULL REFERENCES stg.batches (batch_id),
    row_no INTEGER NOT NULL,
    order_id TEXT,
    order_date_text TEXT,
    customer_id TEXT,
    amount_text TEXT,
    status_text TEXT,
    PRIMARY KEY (batch_id, row_no)
);

CREATE TABLE ods.orders (
    order_id UUID PRIMARY KEY,
    order_date TIMESTAMP NOT NULL,
    user_id INTEGER NOT NULL,
    amount NUMERIC(10, 2) NOT NULL,
    status VARCHAR(50) NOT NULL,
    loaded_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);
