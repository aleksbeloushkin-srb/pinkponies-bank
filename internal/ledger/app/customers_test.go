package app

import (
	"context"
	"errors"
	"testing"

	"github.com/aleksbeloushkin-srb/pinkponies-bank/internal/ledger"
)

func TestCreateCustomerOpensAccountAndRecordsEvent(t *testing.T) {
	f := newFixture()
	res, err := f.svc.CreateCustomer(context.Background(), CreateCustomerRequest{
		IdempotencyKey: "onboard:1", Name: "Clover Hayfield", Currency: "EUR", InitialDepositMinor: 500})
	if err != nil {
		t.Fatal(err)
	}
	if res.Replayed || res.Account.CustomerID != res.Customer.ID || res.Account.PostedMinor != 500 {
		t.Fatalf("result = %+v", res)
	}
	if len(f.store.events) != 1 {
		t.Fatalf("%d events, want 1", len(f.store.events))
	}
	ev := f.store.events[0]
	if ev.Customer.ID != res.Customer.ID || ev.Account.ID != res.Account.ID || ev.OccurredAt != t0 {
		t.Fatalf("event = %+v", ev)
	}
}

func TestCreateCustomerReplays(t *testing.T) {
	f := newFixture()
	req := CreateCustomerRequest{IdempotencyKey: "onboard:1", Name: "Clover Hayfield", Currency: "EUR", InitialDepositMinor: 500}
	first, err := f.svc.CreateCustomer(context.Background(), req)
	if err != nil {
		t.Fatal(err)
	}
	again, err := f.svc.CreateCustomer(context.Background(), req)
	if err != nil || !again.Replayed || again.Customer.ID != first.Customer.ID || again.Account.ID != first.Account.ID {
		t.Fatalf("replay = %+v, %v", again, err)
	}
	other := req
	other.InitialDepositMinor = 600
	if _, err := f.svc.CreateCustomer(context.Background(), other); !errors.Is(err, ledger.ErrIdempotencyConflict) {
		t.Fatalf("same key, other deposit: %v", err)
	}
	if len(f.store.events) != 1 {
		t.Fatalf("%d events, want 1: replays record nothing", len(f.store.events))
	}
}

// The derived key of the first account is already taken by an account
// opened with OpenAccount: refused, and nothing of the customer stays.
func TestCreateCustomerRefusesATakenAccountKey(t *testing.T) {
	f := newFixture()
	f.open(t, "customer:onboard:1", 0)
	_, err := f.svc.CreateCustomer(context.Background(), CreateCustomerRequest{
		IdempotencyKey: "onboard:1", Name: "Account customer:onboard:1", Currency: "EUR"})
	if !errors.Is(err, ledger.ErrIdempotencyConflict) {
		t.Fatalf("err = %v, want ErrIdempotencyConflict", err)
	}
	if len(f.store.customers) != 0 || len(f.store.events) != 0 {
		t.Fatalf("customers %d, events %d after a refusal; want none", len(f.store.customers), len(f.store.events))
	}
}

func TestCreateCustomerValidates(t *testing.T) {
	f := newFixture()
	for name, req := range map[string]CreateCustomerRequest{
		"no key":           {Name: "A", Currency: "EUR"},
		"no name":          {IdempotencyKey: "a", Currency: "EUR"},
		"bad currency":     {IdempotencyKey: "b", Name: "B", Currency: "eur"},
		"negative deposit": {IdempotencyKey: "c", Name: "C", Currency: "EUR", InitialDepositMinor: -1},
	} {
		var verr *ledger.ValidationError
		if _, err := f.svc.CreateCustomer(context.Background(), req); !errors.As(err, &verr) {
			t.Errorf("%s: err = %v, want a ValidationError", name, err)
		}
	}
}
