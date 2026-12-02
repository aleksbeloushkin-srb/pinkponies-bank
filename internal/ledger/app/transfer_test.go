package app

import (
	"context"
	"errors"
	"testing"

	"github.com/google/uuid"

	"github.com/aleksbeloushkin-srb/pinkponies-bank/internal/ledger"
)

func (f *fixture) treasury(t *testing.T) ledger.Account {
	t.Helper()
	f.store.mu.Lock()
	defer f.store.mu.Unlock()
	for _, a := range f.store.accounts {
		if a.Kind == ledger.KindSystem && a.Currency == "EUR" {
			return a
		}
	}
	t.Fatal("no EUR treasury")
	return ledger.Account{}
}

func TestTransferMovesMoneyAtOnce(t *testing.T) {
	f := newFixture()
	src, dst := f.open(t, "src", 1000), f.open(t, "dst", 0)

	res, err := f.svc.Transfer(context.Background(), TransferRequest{
		IdempotencyKey: "move:1", AccountID: src.ID, DestinationID: dst.ID, AmountMinor: 300, Currency: "EUR"})
	if err != nil {
		t.Fatal(err)
	}
	txn := res.Transaction
	if res.Replayed || txn.Kind != ledger.KindInternal || txn.HoldID != uuid.Nil || txn.RequestHash == "" || len(txn.Entries) != 2 {
		t.Fatalf("result = %+v", res)
	}
	if a, b := f.account(t, src.ID), f.account(t, dst.ID); a.PostedMinor != 700 || b.PostedMinor != 300 || a.HeldMinor != 0 {
		t.Fatalf("posted %d and %d, held %d; want 700, 300 and no hold", a.PostedMinor, b.PostedMinor, a.HeldMinor)
	}
}

func TestTransferRefusals(t *testing.T) {
	f := newFixture()
	src, dst := f.open(t, "src", 1000), f.open(t, "dst", 0)
	usd, err := f.svc.OpenAccount(context.Background(), OpenAccountRequest{IdempotencyKey: "usd", Name: "Dollar", Currency: "USD"})
	if err != nil {
		t.Fatal(err)
	}
	treasury := f.treasury(t)

	tests := []struct {
		name string
		req  TransferRequest
		want error
	}{
		{"insufficient funds", TransferRequest{AccountID: src.ID, DestinationID: dst.ID, AmountMinor: 1001, Currency: "EUR"}, ledger.ErrInsufficientFunds},
		{"unknown source", TransferRequest{AccountID: uuid.New(), DestinationID: dst.ID, AmountMinor: 1, Currency: "EUR"}, ledger.ErrAccountNotFound},
		{"unknown destination", TransferRequest{AccountID: src.ID, DestinationID: uuid.New(), AmountMinor: 1, Currency: "EUR"}, ledger.ErrAccountNotFound},
		{"destination in another currency", TransferRequest{AccountID: src.ID, DestinationID: usd.Account.ID, AmountMinor: 1, Currency: "EUR"}, ledger.ErrCurrencyMismatch},
		{"request in another currency", TransferRequest{AccountID: src.ID, DestinationID: dst.ID, AmountMinor: 1, Currency: "USD"}, ledger.ErrCurrencyMismatch},
	}
	for i, tt := range tests {
		tt.req.IdempotencyKey = "k" + string(rune('a'+i))
		if _, err := f.svc.Transfer(context.Background(), tt.req); !errors.Is(err, tt.want) {
			t.Errorf("%s: err = %v, want %v", tt.name, err, tt.want)
		}
	}

	for name, req := range map[string]TransferRequest{
		"same account":  {IdempotencyKey: "x", AccountID: src.ID, DestinationID: src.ID, AmountMinor: 1, Currency: "EUR"},
		"zero amount":   {IdempotencyKey: "y", AccountID: src.ID, DestinationID: dst.ID, Currency: "EUR"},
		"negative":      {IdempotencyKey: "z", AccountID: src.ID, DestinationID: dst.ID, AmountMinor: -1, Currency: "EUR"},
		"to treasury":   {IdempotencyKey: "u", AccountID: src.ID, DestinationID: treasury.ID, AmountMinor: 1, Currency: "EUR"},
		"from treasury": {IdempotencyKey: "v", AccountID: treasury.ID, DestinationID: dst.ID, AmountMinor: 1, Currency: "EUR"},
		"no key":        {AccountID: src.ID, DestinationID: dst.ID, AmountMinor: 1, Currency: "EUR"},
	} {
		var verr *ledger.ValidationError
		if _, err := f.svc.Transfer(context.Background(), req); !errors.As(err, &verr) {
			t.Errorf("%s: err = %v, want a ValidationError", name, err)
		}
	}

	if a := f.account(t, src.ID); a.PostedMinor != 1000 {
		t.Fatalf("a refused transfer must move nothing, posted = %d", a.PostedMinor)
	}
	for _, txn := range f.store.txns {
		if txn.Kind == ledger.KindInternal {
			t.Fatalf("a refused transfer left transaction %s", txn.ID)
		}
	}
}

func TestTransferReplays(t *testing.T) {
	f := newFixture()
	src, dst := f.open(t, "src", 1000), f.open(t, "dst", 0)
	req := TransferRequest{IdempotencyKey: "move:1", AccountID: src.ID, DestinationID: dst.ID, AmountMinor: 300, Currency: "EUR"}

	first, err := f.svc.Transfer(context.Background(), req)
	if err != nil {
		t.Fatal(err)
	}
	drain := req
	drain.IdempotencyKey, drain.AmountMinor = "move:2", 700
	if _, err := f.svc.Transfer(context.Background(), drain); err != nil {
		t.Fatal(err)
	}

	again, err := f.svc.Transfer(context.Background(), req)
	if err != nil || !again.Replayed || again.Transaction.ID != first.Transaction.ID {
		t.Fatalf("replay after the balance changed = %+v, %v; want the first transaction, replayed", again, err)
	}
	other := req
	other.AmountMinor = 299
	if _, err := f.svc.Transfer(context.Background(), other); !errors.Is(err, ledger.ErrIdempotencyConflict) {
		t.Fatalf("same key, other amount: err = %v, want ErrIdempotencyConflict", err)
	}

	hold := f.place(t, "saga:hold", dst, src, 100)
	if _, err := f.svc.CaptureHold(context.Background(), CaptureHoldRequest{IdempotencyKey: "saga:capture", HoldID: hold.Hold.ID}); err != nil {
		t.Fatal(err)
	}
	if _, err := f.svc.Transfer(context.Background(), TransferRequest{
		IdempotencyKey: "saga:capture", AccountID: dst.ID, DestinationID: src.ID, AmountMinor: 100, Currency: "EUR",
	}); !errors.Is(err, ledger.ErrIdempotencyConflict) {
		t.Fatalf("a capture's key: err = %v, want ErrIdempotencyConflict", err)
	}
	if a := f.account(t, src.ID); a.PostedMinor != 100 {
		t.Fatalf("source posted %d, want 100: each transfer counted once", a.PostedMinor)
	}
}
