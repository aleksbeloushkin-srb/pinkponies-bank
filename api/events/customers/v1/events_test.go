package customersv1

import (
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
)

func sample() CustomerEvent {
	return CustomerEvent{
		ID:            uuid.MustParse("0192f0a0-0000-7000-8000-000000000011"),
		Type:          CustomerCreated,
		SchemaVersion: SchemaVersion,
		OccurredAt:    time.Date(2026, 5, 1, 9, 0, 0, 0, time.UTC),
		Customer: Customer{
			ID:        uuid.MustParse("0192f0a0-0000-7000-8000-000000000012"),
			Name:      "Clover Hayfield",
			AccountID: uuid.MustParse("0192f0a0-0000-7000-8000-000000000013"),
			Currency:  "EUR",
		},
	}
}

// The wire format is part of the contract: this golden body must keep
// decoding to the same event, and encoding must produce it.
func TestGoldenBody(t *testing.T) {
	const golden = `{"id":"0192f0a0-0000-7000-8000-000000000011","type":"customer.created","schema_version":1,` +
		`"occurred_at":"2026-05-01T09:00:00Z","customer":{"id":"0192f0a0-0000-7000-8000-000000000012",` +
		`"name":"Clover Hayfield","account_id":"0192f0a0-0000-7000-8000-000000000013","currency":"EUR"}}`
	body, err := Encode(sample())
	if err != nil {
		t.Fatal(err)
	}
	if string(body) != golden {
		t.Fatalf("body\n%s\nwant\n%s", body, golden)
	}
	got, err := Decode([]byte(golden))
	if err != nil || got != sample() {
		t.Fatalf("Decode = %+v, %v", got, err)
	}
}

func TestValidate(t *testing.T) {
	tests := []struct {
		name    string
		change  func(*CustomerEvent)
		unknown bool
	}{
		{"no id", func(e *CustomerEvent) { e.ID = uuid.Nil }, false},
		{"no type", func(e *CustomerEvent) { e.Type = "" }, false},
		{"unknown type", func(e *CustomerEvent) { e.Type = "customer.renamed" }, true},
		{"another schema version", func(e *CustomerEvent) { e.SchemaVersion = 2 }, false},
		{"another schema version of an unknown type", func(e *CustomerEvent) { e.SchemaVersion, e.Type = 2, "customer.renamed" }, false},
		{"no time", func(e *CustomerEvent) { e.OccurredAt = time.Time{} }, false},
		{"no customer id", func(e *CustomerEvent) { e.Customer.ID = uuid.Nil }, false},
		{"no account id", func(e *CustomerEvent) { e.Customer.AccountID = uuid.Nil }, false},
		{"blank name", func(e *CustomerEvent) { e.Customer.Name = " " }, false},
		{"bad currency", func(e *CustomerEvent) { e.Customer.Currency = "eur" }, false},
	}
	for _, tt := range tests {
		e := sample()
		tt.change(&e)
		err := e.Validate()
		if !errors.Is(err, ErrInvalid) {
			t.Errorf("%s: err = %v, want ErrInvalid", tt.name, err)
		}
		if errors.Is(err, ErrUnknownType) != tt.unknown {
			t.Errorf("%s: unknown type = %v, want %v (a version this binary does not know is poison, not skipped)", tt.name, !tt.unknown, tt.unknown)
		}
	}
	if _, err := Encode(CustomerEvent{}); !errors.Is(err, ErrInvalid) {
		t.Fatalf("Encode of an empty event: %v", err)
	}
}

// Unknown fields are ignored: the producer may add them first.
func TestDecodeIgnoresUnknownFields(t *testing.T) {
	body, _ := Encode(sample())
	body = append(body[:len(body)-1], []byte(`,"vip":true}`)...)
	if _, err := Decode(body); err != nil {
		t.Fatal(err)
	}
}
