-- +goose Up

-- A client of the bank. CreateCustomer inserts it together with its first
-- account and the customer.created event, in one transaction.
CREATE TABLE customers (
    id              uuid        PRIMARY KEY,
    name            text        NOT NULL,
    idempotency_key text        NOT NULL,
    request_hash    text        NOT NULL,
    created_at      timestamptz NOT NULL,
    CONSTRAINT customers_idempotency_key_key UNIQUE (idempotency_key)
);

-- NULL for treasuries, for accounts opened before customers existed and
-- for every account the previous version of the binary opens during a
-- rolling deploy.
ALTER TABLE accounts ADD COLUMN customer_id uuid NULL REFERENCES customers (id);
CREATE INDEX accounts_customer_idx ON accounts (customer_id) WHERE customer_id IS NOT NULL;

-- The ledger's outbox, the same shape as the transfers service's, so the
-- shared relay (internal/platform/outbox) publishes it to customers.events.
CREATE TABLE outbox (
    id            bigserial   PRIMARY KEY,
    event_id      uuid        NOT NULL,
    aggregate_id  uuid        NOT NULL,
    type          text        NOT NULL,
    payload       jsonb       NOT NULL,
    created_at    timestamptz NOT NULL,
    published_at  timestamptz NULL,
    claimed_until timestamptz NULL,
    CONSTRAINT outbox_event_id_key UNIQUE (event_id)
);

CREATE INDEX outbox_unpublished_idx ON outbox (id) WHERE published_at IS NULL;

-- +goose Down
DROP TABLE outbox;
DROP INDEX accounts_customer_idx;
ALTER TABLE accounts DROP COLUMN customer_id;
DROP TABLE customers;
