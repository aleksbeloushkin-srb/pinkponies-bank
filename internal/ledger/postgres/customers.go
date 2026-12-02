package postgres

import (
	"context"
	"errors"
	"fmt"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/aleksbeloushkin-srb/pinkponies-bank/internal/ledger"
)

// InsertCustomer stores c unless its idempotency key is taken, and returns
// the stored row either way. ON CONFLICT DO NOTHING keeps the transaction
// usable on a duplicate key: a concurrent call with the same key waits for
// the first one's commit and then reads its row.
func (s *Store) InsertCustomer(ctx context.Context, c ledger.Customer) (ledger.Customer, bool, error) {
	db := s.tx.DB(ctx)
	tag, err := db.Exec(ctx, `
		INSERT INTO customers (id, name, idempotency_key, request_hash, created_at)
		VALUES ($1, $2, $3, $4, $5)
		ON CONFLICT (idempotency_key) DO NOTHING`,
		c.ID, c.Name, c.IdempotencyKey, c.RequestHash, c.CreatedAt)
	if err != nil {
		return ledger.Customer{}, false, fmt.Errorf("insert customer: %w", err)
	}
	if tag.RowsAffected() == 1 {
		return c, true, nil
	}
	var stored ledger.Customer
	err = db.QueryRow(ctx, `
		SELECT id, name, idempotency_key, request_hash, created_at FROM customers WHERE idempotency_key = $1`,
		c.IdempotencyKey).Scan(&stored.ID, &stored.Name, &stored.IdempotencyKey, &stored.RequestHash, &stored.CreatedAt)
	if err != nil {
		return ledger.Customer{}, false, fmt.Errorf("read customer by key: %w", err)
	}
	return stored, false, nil
}

// FirstAccount returns the oldest account of a customer.
func (s *Store) FirstAccount(ctx context.Context, customerID uuid.UUID) (ledger.Account, error) {
	a, err := scanAccount(s.tx.DB(ctx).QueryRow(ctx,
		`SELECT `+accountColumns+` FROM accounts WHERE customer_id = $1 ORDER BY id LIMIT 1`, customerID))
	if errors.Is(err, pgx.ErrNoRows) {
		return ledger.Account{}, fmt.Errorf("%w: no account of customer %s", ledger.ErrAccountNotFound, customerID)
	}
	if err != nil {
		return ledger.Account{}, fmt.Errorf("read first account: %w", err)
	}
	return a, nil
}
