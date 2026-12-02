package app

import (
	"context"
	"fmt"

	"github.com/google/uuid"

	"github.com/aleksbeloushkin-srb/pinkponies-bank/internal/ledger"
)

// TransferRequest is the input of Transfer.
type TransferRequest struct {
	IdempotencyKey string
	AccountID      uuid.UUID
	DestinationID  uuid.UUID
	AmountMinor    int64
	Currency       string
}

// TransferResult is the transaction of an internal transfer and whether the
// call was a replay of an earlier one.
type TransferResult struct {
	Transaction ledger.Transaction
	Replayed    bool
}

// Transfer moves an amount from one customer account to another of the same
// currency at once, as one balanced transaction of kind internal: no hold
// and no risk check. It fails with ledger.ErrInsufficientFunds when the
// source's available balance is too low.
//
// Both account rows are locked, in ascending id order, before the key is
// looked up: two concurrent calls with the same key are serialized, and the
// second one finds the first one's transaction and returns it as a replay;
// transfers in opposite directions between the same accounts take the locks
// in the same order and cannot deadlock. Transactions of every kind share
// one key space, so a key that a deposit or a capture used is a conflict.
func (s *Service) Transfer(ctx context.Context, req TransferRequest) (TransferResult, error) {
	if err := validateKey(req.IdempotencyKey); err != nil {
		return TransferResult{}, err
	}
	currency, err := ledger.ParseCurrency(req.Currency)
	if err != nil {
		return TransferResult{}, err
	}
	if err := ledger.CheckInternalTransfer(req.AccountID, req.DestinationID, req.AmountMinor); err != nil {
		return TransferResult{}, err
	}
	txID, err := s.newID()
	if err != nil {
		return TransferResult{}, fmt.Errorf("generate transaction id: %w", err)
	}
	hash := requestHash(struct {
		Account     string `json:"account_id"`
		Destination string `json:"destination_account_id"`
		Amount      int64  `json:"amount_minor"`
		Currency    string `json:"currency"`
	}{req.AccountID.String(), req.DestinationID.String(), req.AmountMinor, string(currency)})

	var res TransferResult
	err = s.tx.Run(ctx, func(ctx context.Context) error {
		locked, err := s.accounts.LockAccounts(ctx, req.AccountID, req.DestinationID)
		if err != nil {
			return fmt.Errorf("lock accounts: %w", err)
		}
		if txn, ok, err := s.journal.TransactionByKey(ctx, req.IdempotencyKey); err != nil {
			return fmt.Errorf("find transaction: %w", err)
		} else if ok {
			if txn.Kind != ledger.KindInternal || txn.RequestHash != hash {
				return ledger.ErrIdempotencyConflict
			}
			res = TransferResult{Transaction: txn, Replayed: true}
			return nil
		}
		src, dst := locked[req.AccountID], locked[req.DestinationID]
		if err := checkTransferAccounts(src, dst, currency); err != nil {
			return err
		}
		now := s.clock.Now()
		txn, err := ledger.Post(ledger.KindInternal, txID, req.IdempotencyKey, uuid.Nil, currency, now,
			ledger.Leg{Account: &src, AmountMinor: -req.AmountMinor},
			ledger.Leg{Account: &dst, AmountMinor: req.AmountMinor})
		if err != nil {
			return err
		}
		txn.RequestHash = hash
		if txn, err = s.journal.InsertTransaction(ctx, txn); err != nil {
			return fmt.Errorf("store transaction: %w", err)
		}
		if err := s.accounts.SaveBalances(ctx, src, dst); err != nil {
			return fmt.Errorf("save balances: %w", err)
		}
		res = TransferResult{Transaction: txn}
		return nil
	})
	if err != nil {
		return TransferResult{}, err
	}
	if !res.Replayed {
		s.log.InfoContext(ctx, "internal transfer posted", "transaction_id", res.Transaction.ID,
			"account_id", req.AccountID, "destination_account_id", req.DestinationID,
			"amount_minor", req.AmountMinor, "currency", currency)
	}
	return res, nil
}
