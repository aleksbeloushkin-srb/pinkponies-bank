//go:build integration && pilot

package integration

// The given tests of pilot 1: an instant transfer between two customer
// accounts. They talk to the ledger's real gRPC server, so they check the
// contract a client sees (codes, error reasons, replays) and the database
// behind it, not the names inside the service. Each kata of PILOT.md turns
// on one group:
//
//	go test -race -tags "integration pilot" -run 'TestPilot1Step3' ./test/integration/...
//
// and the whole pilot is -run 'TestPilot1'.

import (
	"context"
	"errors"
	"fmt"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	ledgerv1 "github.com/aleksbeloushkin-srb/pinkponies-bank/gen/ledger/v1"
	ledgerapp "github.com/aleksbeloushkin-srb/pinkponies-bank/internal/ledger/app"
	"github.com/aleksbeloushkin-srb/pinkponies-bank/internal/ledger/grpcapi"
)

// pilotLedger is a ledger on the shared database behind its real gRPC
// server, and a plain client of that server.
type pilotLedger struct {
	*ledgerEnv
	client ledgerv1.LedgerServiceClient
}

func newPilotLedger(t *testing.T) *pilotLedger {
	t.Helper()
	e := &pilotLedger{ledgerEnv: newLedgerEnv(t)}
	srv, _ := grpcapi.NewServer(grpcapi.NewHandlers(e.svc, discard()), grpcapi.NewMetrics(prometheus.NewRegistry()), discard())
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	served := make(chan struct{})
	go func() {
		defer close(served)
		_ = srv.Serve(lis)
	}()
	conn, err := grpc.NewClient("passthrough:///"+lis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = conn.Close()
		srv.Stop()
		<-served
	})
	e.client = ledgerv1.NewLedgerServiceClient(conn)
	return e
}

func (e *pilotLedger) transfer(key string, src, dst uuid.UUID, amount int64, currency string) (*ledgerv1.TransferResponse, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	return e.client.Transfer(ctx, &ledgerv1.TransferRequest{
		IdempotencyKey:       key,
		AccountId:            src.String(),
		DestinationAccountId: dst.String(),
		AmountMinor:          amount,
		Currency:             currency,
	})
}

func (e *pilotLedger) posted(t *testing.T, id uuid.UUID) int64 {
	t.Helper()
	a, err := e.svc.Account(context.Background(), id)
	if err != nil {
		t.Fatalf("Account(%s): %v", id, err)
	}
	return a.PostedMinor
}

// mustSucceed fails the test with a hint when the RPC has no handler yet.
func mustSucceed(t *testing.T, what string, err error) {
	t.Helper()
	if status.Code(err) == codes.Unimplemented {
		t.Fatalf("%s: Unimplemented: LedgerService.Transfer has no handler yet (see PILOT.md)", what)
	}
	if err != nil {
		t.Fatalf("%s: %v", what, err)
	}
}

// wantRefusal checks the code and, for a business refusal, the reason of
// the google.rpc.ErrorInfo detail.
func wantRefusal(t *testing.T, what string, err error, code codes.Code, reason ledgerv1.ErrorReason) {
	t.Helper()
	st, _ := status.FromError(err)
	if st.Code() == codes.Unimplemented {
		t.Fatalf("%s: Unimplemented: LedgerService.Transfer has no handler yet (see PILOT.md)", what)
	}
	if st.Code() != code {
		t.Fatalf("%s: code %s (%q), want %s", what, st.Code(), st.Message(), code)
	}
	if reason == ledgerv1.ErrorReason_ERROR_REASON_UNSPECIFIED {
		return
	}
	for _, d := range st.Details() {
		if info, ok := d.(*errdetails.ErrorInfo); ok {
			if info.GetReason() != reason.String() || info.GetDomain() != grpcapi.ErrorDomain {
				t.Fatalf("%s: ErrorInfo %s/%s, want %s/%s", what, info.GetDomain(), info.GetReason(), grpcapi.ErrorDomain, reason)
			}
			return
		}
	}
	t.Fatalf("%s: no ErrorInfo detail, want reason %s", what, reason)
}

// replayOf returns the original result attached to an AlreadyExists replay.
func replayOf(t *testing.T, what string, err error) *ledgerv1.TransferResponse {
	t.Helper()
	st, _ := status.FromError(err)
	if st.Code() != codes.AlreadyExists {
		t.Fatalf("%s: code %s (%q), want AlreadyExists for a replay", what, st.Code(), st.Message())
	}
	for _, d := range st.Details() {
		if resp, ok := d.(*ledgerv1.TransferResponse); ok {
			return resp
		}
	}
	t.Fatalf("%s: the replay carries no TransferResponse detail", what)
	return nil
}

func internalTransactions(t *testing.T) int64 {
	t.Helper()
	return count(t, ledgerDB, `SELECT count(*) FROM transactions WHERE kind = 'internal'`)
}

// Kata 2: the migration. The schema takes an internal transfer without a
// hold, still refuses an internal transfer with a hold and an unknown kind,
// and an insert of the previous version of the binary, which does not know
// the new column, still works during a rolling deploy.
func TestPilot1Step2Schema(t *testing.T) {
	e := newLedgerEnv(t)
	ctx := context.Background()
	a, b := e.open(t, "a", 1_000), e.open(t, "b", 0)
	hold, err := e.svc.PlaceHold(ctx, ledgerapp.PlaceHoldRequest{
		IdempotencyKey: "schema:hold", AccountID: a.ID, DestinationID: b.ID, AmountMinor: 100, Currency: "EUR"})
	if err != nil {
		t.Fatal(err)
	}
	// Each insert runs in its own transaction and is rolled back: only the
	// checks of the schema are under test, and they run at the insert.
	insert := func(kind string, holdID *uuid.UUID, withHash bool) error {
		tx, err := ledgerDB.Begin(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = tx.Rollback(ctx) }()
		if withHash {
			_, err = tx.Exec(ctx, `INSERT INTO transactions (id, kind, idempotency_key, hold_id, request_hash, currency, created_at)
				VALUES ($1, $2, 'schema:key', $3, 'hash', 'EUR', now())`, uuid.New(), kind, holdID)
		} else {
			// The statement of the previous version of the binary.
			_, err = tx.Exec(ctx, `INSERT INTO transactions (id, kind, idempotency_key, hold_id, currency, created_at)
				VALUES ($1, $2, 'schema:key', $3, 'EUR', now())`, uuid.New(), kind, holdID)
		}
		return err
	}

	if err := insert("internal", nil, true); err != nil {
		t.Errorf("an internal transfer without a hold, with a request hash: %v", err)
	}
	if err := insert("internal", &hold.Hold.ID, true); err == nil {
		t.Error("an internal transfer with a hold was accepted; the hold check must stay")
	}
	if err := insert("refund", nil, true); err == nil {
		t.Error("an unknown kind was accepted; the kind check must stay")
	}
	if err := insert("deposit", nil, false); err != nil {
		t.Errorf("the previous binary's insert of a deposit fails: %v", err)
	}
	if err := insert("transfer", &hold.Hold.ID, false); err != nil {
		t.Errorf("the previous binary's insert of a capture fails: %v", err)
	}
}

// Kata 3: the path through. A transfer moves the amount at once as one
// balanced transaction of kind internal, without a hold.
func TestPilot1Step3TransferMovesMoney(t *testing.T) {
	e := newPilotLedger(t)
	a, b := e.open(t, "a", 1_000), e.open(t, "b", 0)

	resp, err := e.transfer("pilot:1", a.ID, b.ID, 300, "EUR")
	mustSucceed(t, "Transfer", err)
	txn := resp.GetTransaction()
	if txn.GetKind() != ledgerv1.TransactionKind_TRANSACTION_KIND_INTERNAL || txn.GetHoldId() != "" || txn.GetCurrency() != "EUR" {
		t.Errorf("transaction kind %s, hold %q, currency %q; want INTERNAL, no hold, EUR", txn.GetKind(), txn.GetHoldId(), txn.GetCurrency())
	}
	got := map[string]int64{}
	for _, en := range txn.GetEntries() {
		got[en.GetAccountId()] += en.GetAmountMinor()
	}
	if len(txn.GetEntries()) != 2 || got[a.ID.String()] != -300 || got[b.ID.String()] != 300 {
		t.Errorf("entries %v, want -300 on the source and +300 on the destination", txn.GetEntries())
	}
	if pa, pb := e.posted(t, a.ID), e.posted(t, b.ID); pa != 700 || pb != 300 {
		t.Errorf("posted %d and %d, want 700 and 300", pa, pb)
	}
	if n := internalTransactions(t); n != 1 {
		t.Errorf("%d internal transactions, want 1", n)
	}
	checkLedgerBooks(t, 1_000)
}

// Kata 4: refusals. Each one leaves no transaction and no balance change.
func TestPilot1Step4Refusals(t *testing.T) {
	e := newPilotLedger(t)
	a, b := e.open(t, "a", 1_000), e.open(t, "b", 0)
	usd, err := e.svc.OpenAccount(context.Background(), ledgerapp.OpenAccountRequest{
		IdempotencyKey: "open:usd", Name: "usd", Currency: "USD", InitialDepositMinor: 0})
	if err != nil {
		t.Fatal(err)
	}
	var treasury uuid.UUID
	if err := ledgerDB.QueryRow(context.Background(),
		`SELECT id FROM accounts WHERE kind = 'system' AND currency = 'EUR'`).Scan(&treasury); err != nil {
		t.Fatalf("treasury: %v", err)
	}

	for _, c := range []struct {
		name     string
		src, dst uuid.UUID
		amount   int64
		currency string
		code     codes.Code
		reason   ledgerv1.ErrorReason
	}{
		{"more than available", a.ID, b.ID, 1_001, "EUR", codes.FailedPrecondition, ledgerv1.ErrorReason_INSUFFICIENT_FUNDS},
		{"to itself", a.ID, a.ID, 100, "EUR", codes.InvalidArgument, ledgerv1.ErrorReason_ERROR_REASON_UNSPECIFIED},
		{"zero amount", a.ID, b.ID, 0, "EUR", codes.InvalidArgument, ledgerv1.ErrorReason_ERROR_REASON_UNSPECIFIED},
		{"negative amount", a.ID, b.ID, -100, "EUR", codes.InvalidArgument, ledgerv1.ErrorReason_ERROR_REASON_UNSPECIFIED},
		{"to an account in another currency", a.ID, usd.Account.ID, 100, "EUR", codes.FailedPrecondition, ledgerv1.ErrorReason_CURRENCY_MISMATCH},
		{"in a currency of neither account", a.ID, b.ID, 100, "USD", codes.FailedPrecondition, ledgerv1.ErrorReason_CURRENCY_MISMATCH},
		{"to an unknown account", a.ID, uuid.New(), 100, "EUR", codes.NotFound, ledgerv1.ErrorReason_ACCOUNT_NOT_FOUND},
		{"to the treasury", a.ID, treasury, 100, "EUR", codes.InvalidArgument, ledgerv1.ErrorReason_ERROR_REASON_UNSPECIFIED},
		{"from the treasury", treasury, b.ID, 100, "EUR", codes.InvalidArgument, ledgerv1.ErrorReason_ERROR_REASON_UNSPECIFIED},
	} {
		t.Run(c.name, func(t *testing.T) {
			_, err := e.transfer("refused:"+c.name, c.src, c.dst, c.amount, c.currency)
			wantRefusal(t, c.name, err, c.code, c.reason)
		})
	}
	if n := internalTransactions(t); n != 0 {
		t.Errorf("%d internal transactions after refusals, want 0", n)
	}
	if pa, pb := e.posted(t, a.ID), e.posted(t, b.ID); pa != 1_000 || pb != 0 {
		t.Errorf("posted %d and %d after refusals, want 1000 and 0", pa, pb)
	}
	checkLedgerBooks(t, 1_000)
}

// Kata 5: idempotency. A replay returns the original transaction as
// AlreadyExists, even when the balance has changed since; the key with
// another request, or a key another kind of transaction used, is refused.
func TestPilot1Step5Idempotency(t *testing.T) {
	e := newPilotLedger(t)
	a, b := e.open(t, "a", 1_000), e.open(t, "b", 0)

	first, err := e.transfer("pilot:same", a.ID, b.ID, 300, "EUR")
	mustSucceed(t, "first call", err)
	_, err = e.transfer("pilot:drain", a.ID, b.ID, 700, "EUR")
	mustSucceed(t, "drain the source", err)

	_, err = e.transfer("pilot:same", a.ID, b.ID, 300, "EUR")
	if orig := replayOf(t, "replay after the balance changed", err); orig.GetTransaction().GetId() != first.GetTransaction().GetId() {
		t.Errorf("replay returned transaction %s, want the original %s", orig.GetTransaction().GetId(), first.GetTransaction().GetId())
	}
	_, err = e.transfer("pilot:same", a.ID, b.ID, 299, "EUR")
	wantRefusal(t, "the same key with another amount", err, codes.InvalidArgument, ledgerv1.ErrorReason_IDEMPOTENCY_KEY_REUSED)
	_, err = e.transfer("pilot:same", b.ID, a.ID, 300, "EUR")
	wantRefusal(t, "the same key in the other direction", err, codes.InvalidArgument, ledgerv1.ErrorReason_IDEMPOTENCY_KEY_REUSED)

	// A capture of a hold stores its key in the same journal.
	ctx := context.Background()
	hold, err := e.svc.PlaceHold(ctx, ledgerapp.PlaceHoldRequest{
		IdempotencyKey: "saga:hold", AccountID: b.ID, DestinationID: a.ID, AmountMinor: 100, Currency: "EUR"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := e.svc.CaptureHold(ctx, ledgerapp.CaptureHoldRequest{IdempotencyKey: "saga:capture", HoldID: hold.Hold.ID}); err != nil {
		t.Fatal(err)
	}
	_, err = e.transfer("saga:capture", b.ID, a.ID, 100, "EUR")
	wantRefusal(t, "a key a capture used", err, codes.InvalidArgument, ledgerv1.ErrorReason_IDEMPOTENCY_KEY_REUSED)

	if pa, pb := e.posted(t, a.ID), e.posted(t, b.ID); pa != 100 || pb != 900 {
		t.Errorf("posted %d and %d, want 100 and 900: each transfer counted once", pa, pb)
	}
	if n := internalTransactions(t); n != 2 {
		t.Errorf("%d internal transactions, want 2", n)
	}
	checkLedgerBooks(t, 1_000)
}

// Kata 6: concurrency. Forty transfers in both directions between the same
// two accounts at once finish without a deadlock, and twenty calls with one
// key make one transaction. Forty keep the queue on the two rows well within
// the lock timeout of the test database on a small machine under -race.
func TestPilot1Step6OppositeTransfersAtOnce(t *testing.T) {
	e := newPilotLedger(t)
	a, b := e.open(t, "a", 5_000), e.open(t, "b", 5_000)
	const calls = 40

	var (
		wg            sync.WaitGroup
		mu            sync.Mutex
		succeeded     int64
		unimplemented bool
		start         = make(chan struct{})
	)
	for i := range calls {
		wg.Add(1)
		go func() {
			defer wg.Done()
			src, dst := a.ID, b.ID
			if i%2 == 1 {
				src, dst = dst, src
			}
			<-start
			_, err := e.transfer(fmt.Sprint("both-ways:", i), src, dst, 1+int64(i%7)*100, "EUR")
			mu.Lock()
			defer mu.Unlock()
			switch st, _ := status.FromError(err); {
			case err == nil:
				succeeded++
			case st.Code() == codes.FailedPrecondition:
				// Refused for funds: allowed, the order of the calls is random.
			case st.Code() == codes.Unimplemented:
				unimplemented = true
			default:
				t.Errorf("transfer %d: code %s (%q); a deadlock or a lost lock surfaces here", i, st.Code(), st.Message())
			}
		}()
	}
	close(start)
	wg.Wait()
	if unimplemented {
		t.Fatal("Unimplemented: LedgerService.Transfer has no handler yet (see PILOT.md)")
	}

	if n := internalTransactions(t); n != succeeded {
		t.Errorf("%d internal transactions, %d successful calls", n, succeeded)
	}
	if succeeded == 0 {
		t.Error("no transfer succeeded")
	}
	checkLedgerBooks(t, 10_000)
}

func TestPilot1Step6ConcurrentReplays(t *testing.T) {
	e := newPilotLedger(t)
	a, b := e.open(t, "a", 1_000), e.open(t, "b", 0)
	const calls = 20

	// Hold the source row in a transaction of the test, so that the calls
	// pile up at the row lock and run the race all together when it is
	// released, whatever the scheduler does.
	ctx := context.Background()
	blocker, err := ledgerDB.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = blocker.Rollback(ctx) }()
	if _, err := blocker.Exec(ctx, `SELECT 1 FROM accounts WHERE id = $1 FOR UPDATE`, a.ID); err != nil {
		t.Fatal(err)
	}

	var (
		wg       sync.WaitGroup
		mu       sync.Mutex
		firsts   int
		ids      = map[string]bool{}
		start    = make(chan struct{})
		errList  []error
		returned atomic.Int64
	)
	for range calls {
		wg.Add(1)
		go func() {
			defer wg.Done()
			defer returned.Add(1)
			<-start
			resp, err := e.transfer("pilot:race", a.ID, b.ID, 300, "EUR")
			mu.Lock()
			defer mu.Unlock()
			switch st, _ := status.FromError(err); {
			case err == nil:
				firsts++
				ids[resp.GetTransaction().GetId()] = true
			case st.Code() == codes.AlreadyExists:
				for _, d := range st.Details() {
					if r, ok := d.(*ledgerv1.TransferResponse); ok {
						ids[r.GetTransaction().GetId()] = true
					}
				}
			case st.Code() == codes.Unimplemented:
				errList = append(errList, errors.New("Unimplemented: LedgerService.Transfer has no handler yet (see PILOT.md)"))
			default:
				errList = append(errList, fmt.Errorf("code %s (%q)", st.Code(), st.Message()))
			}
		}()
	}
	close(start)
	waitForLockWaiters(t, calls, 10*time.Second, func() bool { return returned.Load() == calls })
	if err := blocker.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	wg.Wait()

	if len(errList) > 0 {
		t.Fatalf("%d of %d calls failed instead of replaying; the first: %v", len(errList), calls, errList[0])
	}
	if firsts != 1 || len(ids) != 1 {
		t.Fatalf("%d first executions and %d distinct transactions, want 1 and 1", firsts, len(ids))
	}
	if pa := e.posted(t, a.ID); pa != 700 {
		t.Errorf("source posted %d, want 700: debited exactly once", pa)
	}
	checkLedgerBooks(t, 1_000)
}

// waitForLockWaiters waits until n sessions of the ledger database wait for
// a lock, all calls have returned, or the timeout passes: a design that
// waits elsewhere still runs.
func waitForLockWaiters(t *testing.T, n int, timeout time.Duration, allReturned func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) && !allReturned() {
		if count(t, ledgerDB, `SELECT count(*) FROM pg_stat_activity
			WHERE datname = current_database() AND wait_event_type = 'Lock'`) >= int64(n) {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
}
