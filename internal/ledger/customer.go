package ledger

import (
	"log/slog"
	"time"

	"github.com/google/uuid"
)

// Customer is a client of the bank. CreateCustomer creates it together
// with its first account.
type Customer struct {
	ID   uuid.UUID
	Name string
	// IdempotencyKey and RequestHash identify the CreateCustomer request.
	IdempotencyKey string
	RequestHash    string
	CreatedAt      time.Time
}

// NewCustomer builds a customer.
func NewCustomer(id uuid.UUID, name, idempotencyKey, requestHash string, now time.Time) (Customer, error) {
	if err := validateName(name); err != nil {
		return Customer{}, err
	}
	return Customer{ID: id, Name: name, IdempotencyKey: idempotencyKey, RequestHash: requestHash, CreatedAt: now}, nil
}

// LogValue keeps the name, client data, out of the logs.
func (c Customer) LogValue() slog.Value {
	return slog.GroupValue(slog.String("id", c.ID.String()))
}

// CustomerCreated is the event of a new customer and their first account.
// It is recorded in the outbox in the transaction that creates both.
type CustomerCreated struct {
	ID         uuid.UUID
	Customer   Customer
	Account    Account
	OccurredAt time.Time
}
