-- +goose Up

-- An internal transfer moves money between two customer accounts at once,
-- without a hold. The check is widened, so every row the previous version
-- of the binary writes during a rolling deploy still passes it, and
-- transactions_transfer_has_hold keeps an internal transfer without a hold.
ALTER TABLE transactions DROP CONSTRAINT transactions_kind_check;
ALTER TABLE transactions ADD CONSTRAINT transactions_kind_check
    CHECK (kind IN ('deposit', 'transfer', 'internal'));

-- The fingerprint of an internal transfer's request, to refuse a replay of
-- its key with another request. NULL for the other kinds, and for every row
-- the previous version of the binary inserts, since it does not know the
-- column.
ALTER TABLE transactions ADD COLUMN request_hash text NULL;

-- +goose Down
-- Fails while internal transfers exist: dropping them would lose money
-- movements, so they have to be dealt with by hand first.
ALTER TABLE transactions DROP COLUMN request_hash;
ALTER TABLE transactions DROP CONSTRAINT transactions_kind_check;
ALTER TABLE transactions ADD CONSTRAINT transactions_kind_check
    CHECK (kind IN ('deposit', 'transfer'));
