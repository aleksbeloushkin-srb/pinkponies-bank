// Package customersv1 is the contract of the customers.events topic: the
// JSON schema of the events the ledger publishes about customers, and the
// topic names. The Kafka headers are those of eventsv1 (event-id,
// event-type, content-type). Producer and consumers depend on this package
// and on nothing of each other.
//
// Delivery is at least once: a consumer deduplicates by ID. The key of a
// record is the customer id, so the events of one customer keep their
// order.
//
// Compatibility rules for version 1: fields may be added, never removed or
// renamed, and consumers ignore fields they do not know. A breaking change
// is a new SchemaVersion and a new package; a consumer refuses a version it
// does not know, and the record goes to the dead-letter topic.
package customersv1

import (
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strings"
	"time"

	"github.com/google/uuid"
)

// Topic names.
const (
	// TopicCustomers carries the events of customers, keyed by customer id.
	TopicCustomers = "customers.events"
	// TopicCustomersDLQ receives events a consumer could not process after
	// its retries.
	TopicCustomersDLQ = "customers.events.dlq"
)

// SchemaVersion is the version of the event body described here.
const SchemaVersion = 1

// Type is an event type.
type Type string

// Event types.
const (
	// CustomerCreated: a customer and their first account were created.
	CustomerCreated Type = "customer.created"
)

// Types lists every event type.
var Types = []Type{CustomerCreated}

// CustomerEvent is the body of a message on TopicCustomers.
type CustomerEvent struct {
	// ID identifies the event; consumers deduplicate by it.
	ID            uuid.UUID `json:"id"`
	Type          Type      `json:"type"`
	SchemaVersion int       `json:"schema_version"`
	OccurredAt    time.Time `json:"occurred_at"`
	Customer      Customer  `json:"customer"`
}

// Customer is the customer as of the event, with their first account.
type Customer struct {
	ID        uuid.UUID `json:"id"`
	Name      string    `json:"name"`
	AccountID uuid.UUID `json:"account_id"`
	Currency  string    `json:"currency"`
}

// ErrInvalid wraps every validation failure of Decode and Validate.
var ErrInvalid = errors.New("invalid customer event")

// ErrUnknownType wraps ErrInvalid for an event type this version of the
// contract does not list: consumers skip it rather than treat it as poison,
// because a producer may add a type before its consumers know it.
var ErrUnknownType = fmt.Errorf("%w: unknown type", ErrInvalid)

var currencyPattern = regexp.MustCompile(`^[A-Z]{3}$`)

// Validate checks the fields a consumer relies on.
func (e CustomerEvent) Validate() error {
	fail := func(reason string) error { return fmt.Errorf("%w: %s", ErrInvalid, reason) }
	switch {
	case e.ID == uuid.Nil:
		return fail("id is missing")
	case e.Type == "":
		return fail("type is missing")
	case e.SchemaVersion != SchemaVersion:
		return fail(fmt.Sprintf("schema version %d is not %d", e.SchemaVersion, SchemaVersion))
	case !slices.Contains(Types, e.Type):
		return fmt.Errorf("%w %q", ErrUnknownType, e.Type)
	case e.OccurredAt.IsZero():
		return fail("occurred_at is missing")
	case e.Customer.ID == uuid.Nil || e.Customer.AccountID == uuid.Nil:
		return fail("customer ids are missing")
	case strings.TrimSpace(e.Customer.Name) == "":
		return fail("name is missing")
	case !currencyPattern.MatchString(e.Customer.Currency):
		return fail("currency must be an ISO 4217 code")
	}
	return nil
}

// Encode returns the JSON body of e after validating it.
func Encode(e CustomerEvent) ([]byte, error) {
	if err := e.Validate(); err != nil {
		return nil, err
	}
	return json.Marshal(e)
}

// Decode parses and validates a message body. Unknown fields are ignored.
func Decode(b []byte) (CustomerEvent, error) {
	var e CustomerEvent
	if err := json.Unmarshal(b, &e); err != nil {
		return CustomerEvent{}, fmt.Errorf("%w: %w", ErrInvalid, err)
	}
	if err := e.Validate(); err != nil {
		return CustomerEvent{}, err
	}
	return e, nil
}
