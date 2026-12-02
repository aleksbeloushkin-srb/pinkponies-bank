package postgres

import (
	"context"
	"errors"
	"time"

	"github.com/aleksbeloushkin-srb/pinkponies-bank/internal/platform/outbox"
	"github.com/aleksbeloushkin-srb/pinkponies-bank/pkg/txctx"
)

// Outbox is the ledger's outbox store, the Store of the shared relay
// (internal/platform/outbox) that publishes customers.events. Pilot 2
// writes it (see PILOT.md). The given tests build it with NewOutbox, so keep
// that name and signature; everything inside is yours.
type Outbox struct{}

// NewOutbox returns the ledger's outbox store.
func NewOutbox(*txctx.Manager) *Outbox {
	return &Outbox{}
}

var errOutboxNotImplemented = errors.New("pilot 2: the ledger's outbox store is not implemented yet")

// Claim leases unpublished events for the relay.
func (o *Outbox) Claim(context.Context, time.Time, int, time.Duration) ([]outbox.Record, error) {
	return nil, errOutboxNotImplemented
}

// MarkPublished stamps events as published.
func (o *Outbox) MarkPublished(context.Context, []int64, time.Time) error {
	return errOutboxNotImplemented
}

// Release returns claimed events to the queue.
func (o *Outbox) Release(context.Context, []int64) error {
	return errOutboxNotImplemented
}
