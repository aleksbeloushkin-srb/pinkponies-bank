package postgres

import (
	"cmp"
	"context"
	"fmt"
	"slices"
	"time"

	customersv1 "github.com/aleksbeloushkin-srb/pinkponies-bank/api/events/customers/v1"
	"github.com/aleksbeloushkin-srb/pinkponies-bank/internal/ledger"
	"github.com/aleksbeloushkin-srb/pinkponies-bank/internal/platform/outbox"
	"github.com/aleksbeloushkin-srb/pinkponies-bank/pkg/txctx"
)

// Outbox stores the ledger's integration events next to the data they
// describe, and is the Store of the shared relay that publishes them to
// customers.events.
type Outbox struct {
	tx    *txctx.Manager
	ready chan struct{}
}

// NewOutbox returns the ledger's outbox store.
func NewOutbox(tx *txctx.Manager) *Outbox {
	return &Outbox{tx: tx, ready: make(chan struct{}, 1)}
}

// Ready receives a value after a transaction that recorded an event
// commits, so the local relay publishes without waiting for its next poll.
func (o *Outbox) Ready() <-chan struct{} {
	return o.ready
}

func (o *Outbox) signal(context.Context) {
	select {
	case o.ready <- struct{}{}:
	default:
	}
}

// Record encodes e in the customersv1 wire format and inserts it in the
// caller's transaction; the mapping to the contract happens here, at the
// boundary. The aggregate is the customer: the relay keys the record by
// it, so the events of one customer stay in order.
func (o *Outbox) Record(ctx context.Context, e ledger.CustomerCreated) error {
	payload, err := customersv1.Encode(customersv1.CustomerEvent{
		ID:            e.ID,
		Type:          customersv1.CustomerCreated,
		SchemaVersion: customersv1.SchemaVersion,
		OccurredAt:    e.OccurredAt.UTC(),
		Customer: customersv1.Customer{
			ID:        e.Customer.ID,
			Name:      e.Customer.Name,
			AccountID: e.Account.ID,
			Currency:  string(e.Account.Currency),
		},
	})
	if err != nil {
		return fmt.Errorf("encode event: %w", err)
	}
	_, err = o.tx.DB(ctx).Exec(ctx, `
		INSERT INTO outbox (event_id, aggregate_id, type, payload, created_at) VALUES ($1, $2, $3, $4, $5)`,
		e.ID, e.Customer.ID, string(customersv1.CustomerCreated), payload, e.OccurredAt)
	if err != nil {
		return fmt.Errorf("insert outbox event: %w", err)
	}
	txctx.AfterCommit(ctx, o.signal)
	return nil
}

// Claim leases up to limit unpublished events in id order, in one
// statement that commits at once, as the transfers outbox does.
func (o *Outbox) Claim(ctx context.Context, now time.Time, limit int, lease time.Duration) ([]outbox.Record, error) {
	rows, err := o.tx.DB(ctx).Query(ctx, `
		WITH batch AS MATERIALIZED (
			SELECT id FROM outbox
			WHERE published_at IS NULL
			  AND (claimed_until IS NULL OR claimed_until <= $1)
			ORDER BY id
			LIMIT $3
			FOR UPDATE SKIP LOCKED
		)
		UPDATE outbox o
		SET claimed_until = $2
		FROM batch
		WHERE o.id = batch.id
		RETURNING o.id, o.event_id, o.aggregate_id, o.type, o.payload, o.created_at`,
		now, now.Add(lease), limit)
	if err != nil {
		return nil, fmt.Errorf("claim outbox: %w", err)
	}
	defer rows.Close()

	var out []outbox.Record
	for rows.Next() {
		var r outbox.Record
		if err := rows.Scan(&r.ID, &r.EventID, &r.AggregateID, &r.Type, &r.Payload, &r.CreatedAt); err != nil {
			return nil, fmt.Errorf("scan outbox: %w", err)
		}
		out = append(out, r)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("claim outbox: %w", err)
	}
	// RETURNING has no defined order; publishing must follow the id order.
	slices.SortFunc(out, func(a, b outbox.Record) int { return cmp.Compare(a.ID, b.ID) })
	return out, nil
}

// MarkPublished stamps the given events as published.
func (o *Outbox) MarkPublished(ctx context.Context, ids []int64, at time.Time) error {
	_, err := o.tx.DB(ctx).Exec(ctx,
		`UPDATE outbox SET published_at = $2, claimed_until = NULL WHERE id = ANY($1)`, ids, at)
	if err != nil {
		return fmt.Errorf("mark outbox published: %w", err)
	}
	return nil
}

// Release returns claimed but unpublished events to the queue at once.
func (o *Outbox) Release(ctx context.Context, ids []int64) error {
	_, err := o.tx.DB(ctx).Exec(ctx,
		`UPDATE outbox SET claimed_until = NULL WHERE id = ANY($1) AND published_at IS NULL`, ids)
	if err != nil {
		return fmt.Errorf("release outbox: %w", err)
	}
	return nil
}
