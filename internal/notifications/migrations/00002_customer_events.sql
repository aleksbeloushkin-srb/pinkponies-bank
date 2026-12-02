-- +goose Up

-- The service also consumes customers.events, whose events belong to a
-- customer, not a transfer: the transfer column becomes optional in both
-- tables. A welcome notification has no transfer.
--
-- Deploy order: every notifications instance must run the new binary
-- before the ledger relay is switched on (LEDGER_RELAY_ENABLED). The
-- previous binary reads transfer_id as NOT NULL, so a welcome notification
-- in an account's feed would fail its read until it is replaced.
ALTER TABLE processed_events ALTER COLUMN transfer_id DROP NOT NULL;
ALTER TABLE notifications ALTER COLUMN transfer_id DROP NOT NULL;

-- +goose Down
-- Fails while customer events or welcome notifications exist.
ALTER TABLE notifications ALTER COLUMN transfer_id SET NOT NULL;
ALTER TABLE processed_events ALTER COLUMN transfer_id SET NOT NULL;
