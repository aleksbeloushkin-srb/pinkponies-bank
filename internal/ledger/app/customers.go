package app

import (
	"context"
	"fmt"

	"github.com/aleksbeloushkin-srb/pinkponies-bank/internal/ledger"
)

// CreateCustomerRequest is the input of CreateCustomer.
type CreateCustomerRequest struct {
	IdempotencyKey string
	// Name is the customer's name and the name of the first account.
	Name     string
	Currency string
	// InitialDepositMinor, if positive, funds the first account from the
	// treasury, as OpenAccount does.
	InitialDepositMinor int64
}

// CreateCustomerResult is the customer, their first account and whether the
// call was a replay of an earlier one.
type CreateCustomerResult struct {
	Customer ledger.Customer
	Account  ledger.Account
	Replayed bool
}

// accountKeyPrefix makes the key of a customer's first account from the
// key of CreateCustomer, so a replay finds the same account.
const accountKeyPrefix = "customer:"

// CreateCustomer creates a customer, opens their first account and records
// a customer.created event, all in one transaction: no customer without its
// event, no event without its customer. The relay publishes the event after
// the commit.
//
// The customer row is inserted first with ON CONFLICT DO NOTHING: a
// concurrent call with the same key waits on the unique index for the first
// one's commit and then returns its customer as a replay, with no second
// account and no second event. The same key with another request is
// ledger.ErrIdempotencyConflict.
func (s *Service) CreateCustomer(ctx context.Context, req CreateCustomerRequest) (CreateCustomerResult, error) {
	if err := validateKey(req.IdempotencyKey); err != nil {
		return CreateCustomerResult{}, err
	}
	if len(accountKeyPrefix)+len(req.IdempotencyKey) > MaxIdempotencyKeyLen {
		return CreateCustomerResult{}, &ledger.ValidationError{Field: "idempotency_key",
			Reason: fmt.Sprintf("must be at most %d characters", MaxIdempotencyKeyLen-len(accountKeyPrefix))}
	}
	currency, err := ledger.ParseCurrency(req.Currency)
	if err != nil {
		return CreateCustomerResult{}, err
	}
	if req.InitialDepositMinor < 0 || req.InitialDepositMinor > ledger.MaxAmountMinor {
		return CreateCustomerResult{}, &ledger.ValidationError{Field: "initial_deposit_minor", Reason: "must be between 0 and the maximum amount"}
	}
	customerID, err := s.newID()
	if err != nil {
		return CreateCustomerResult{}, fmt.Errorf("generate customer id: %w", err)
	}
	eventID, err := s.newID()
	if err != nil {
		return CreateCustomerResult{}, fmt.Errorf("generate event id: %w", err)
	}
	now := s.clock.Now()
	hash := requestHash(struct {
		Name     string `json:"name"`
		Currency string `json:"currency"`
		Deposit  int64  `json:"initial_deposit_minor"`
	}{req.Name, string(currency), req.InitialDepositMinor})
	customer, err := ledger.NewCustomer(customerID, req.Name, req.IdempotencyKey, hash, now)
	if err != nil {
		return CreateCustomerResult{}, err
	}

	var res CreateCustomerResult
	err = s.tx.Run(ctx, func(ctx context.Context) error {
		stored, inserted, err := s.customers.InsertCustomer(ctx, customer)
		if err != nil {
			return fmt.Errorf("store customer: %w", err)
		}
		if !inserted {
			if stored.RequestHash != hash {
				return ledger.ErrIdempotencyConflict
			}
			acct, err := s.customers.FirstAccount(ctx, stored.ID)
			if err != nil {
				return fmt.Errorf("first account: %w", err)
			}
			res = CreateCustomerResult{Customer: stored, Account: acct, Replayed: true}
			return nil
		}
		opened, err := s.openAccount(ctx, OpenAccountRequest{
			IdempotencyKey:      accountKeyPrefix + req.IdempotencyKey,
			Name:                req.Name,
			Currency:            req.Currency,
			InitialDepositMinor: req.InitialDepositMinor,
		}, stored.ID)
		if err != nil {
			return fmt.Errorf("open first account: %w", err)
		}
		if opened.Replayed {
			// An account opened earlier with this derived key by OpenAccount:
			// it belongs to no customer, so the key is taken.
			return ledger.ErrIdempotencyConflict
		}
		if err := s.outbox.Record(ctx, ledger.CustomerCreated{
			ID: eventID, Customer: stored, Account: opened.Account, OccurredAt: now,
		}); err != nil {
			return fmt.Errorf("record event: %w", err)
		}
		res = CreateCustomerResult{Customer: stored, Account: opened.Account}
		return nil
	})
	if err != nil {
		return CreateCustomerResult{}, err
	}
	if !res.Replayed {
		s.log.InfoContext(ctx, "customer created", "customer", res.Customer, "account", res.Account)
	}
	return res, nil
}
