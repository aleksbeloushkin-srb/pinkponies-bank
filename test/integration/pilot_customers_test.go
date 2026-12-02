//go:build integration && pilot

package integration

// The given tests of pilot 2: a customer and their first account created
// with a customer.created event through the ledger's outbox, published by
// the shared relay to Kafka and turned into one welcome notification. Each
// kata of PILOT.md turns on one group:
//
//	go test -race -tags "integration pilot" -run 'TestPilot2Step2' ./test/integration/...
//
// Two names are fixed by the condition, because the tests reach them from
// outside: ledger/postgres.NewOutbox, the outbox store the relay uses, and
// notifications/app.(*Service).Customers, the handler of customers.events.
// The wire format of the event is fixed too: it is a contract between
// services. Everything else is yours to name.

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	eventsv1 "github.com/aleksbeloushkin-srb/pinkponies-bank/api/events/v1"
	ledgerv1 "github.com/aleksbeloushkin-srb/pinkponies-bank/gen/ledger/v1"
	ledgerpg "github.com/aleksbeloushkin-srb/pinkponies-bank/internal/ledger/postgres"
	"github.com/aleksbeloushkin-srb/pinkponies-bank/internal/notifications/app"
	"github.com/aleksbeloushkin-srb/pinkponies-bank/internal/platform/kafkapub"
	"github.com/aleksbeloushkin-srb/pinkponies-bank/internal/platform/outbox"
	"github.com/aleksbeloushkin-srb/pinkponies-bank/pkg/txctx"
)

const welcomeKind = "customer_welcome"

// newCustomersLedger is a pilot ledger with the customers and the outbox
// emptied as well: an earlier test's keys must not replay here.
func newCustomersLedger(t *testing.T) *pilotLedger {
	t.Helper()
	e := newPilotLedger(t)
	if _, err := ledgerDB.Exec(context.Background(),
		`TRUNCATE customers, outbox, accounts, entries, transactions, holds RESTART IDENTITY CASCADE`); err != nil {
		t.Fatalf("Step 1 first: the customers and outbox tables of the ledger are missing (see PILOT.md): %v", err)
	}
	return e
}

func (e *pilotLedger) createCustomer(key, name, currency string, deposit int64) (*ledgerv1.CreateCustomerResponse, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	return e.client.CreateCustomer(ctx, &ledgerv1.CreateCustomerRequest{
		IdempotencyKey: key, Name: name, Currency: currency, InitialDepositMinor: deposit,
	})
}

func mustCreate(t *testing.T, what string, err error) {
	t.Helper()
	if status.Code(err) == codes.Unimplemented {
		t.Fatalf("%s: Unimplemented: LedgerService.CreateCustomer has no handler yet (see PILOT.md)", what)
	}
	if err != nil {
		t.Fatalf("%s: %v", what, err)
	}
}

// customerEventJSON is the wire format of customer.created, as a consumer
// reads it.
type customerEventJSON struct {
	ID            string `json:"id"`
	Type          string `json:"type"`
	SchemaVersion int    `json:"schema_version"`
	OccurredAt    string `json:"occurred_at"`
	Customer      struct {
		ID        string `json:"id"`
		Name      string `json:"name"`
		AccountID string `json:"account_id"`
		Currency  string `json:"currency"`
	} `json:"customer"`
}

func checkEventBody(t *testing.T, what string, body []byte, resp *ledgerv1.CreateCustomerResponse) customerEventJSON {
	t.Helper()
	var ev customerEventJSON
	if err := json.Unmarshal(body, &ev); err != nil {
		t.Fatalf("%s: body %s: %v", what, body, err)
	}
	if _, err := uuid.Parse(ev.ID); err != nil || ev.Type != "customer.created" || ev.SchemaVersion != 1 {
		t.Errorf("%s: id %q, type %q, schema_version %d; want a uuid, customer.created, 1", what, ev.ID, ev.Type, ev.SchemaVersion)
	}
	if _, err := time.Parse(time.RFC3339Nano, ev.OccurredAt); err != nil {
		t.Errorf("%s: occurred_at %q is not RFC 3339", what, ev.OccurredAt)
	}
	c := ev.Customer
	if c.ID != resp.GetCustomer().GetId() || c.Name != resp.GetCustomer().GetName() ||
		c.AccountID != resp.GetAccount().GetId() || c.Currency != resp.GetAccount().GetCurrency() {
		t.Errorf("%s: customer %+v, want id %s, name %q, account %s, currency %s", what, c,
			resp.GetCustomer().GetId(), resp.GetCustomer().GetName(), resp.GetAccount().GetId(), resp.GetAccount().GetCurrency())
	}
	return ev
}

func newCustomersRelay(t *testing.T, store outbox.Store, topic string, clk *clock) *outbox.Relay {
	t.Helper()
	cl := newKafkaClient(t, kafkapub.ProducerOptions(5*time.Second)...)
	return outbox.NewRelay(store, kafkapub.New(cl, topic), clk, nil, outbox.NewMetrics(prometheus.NewRegistry()),
		outbox.Config{Interval: time.Hour, Batch: 50, Lease: time.Minute, PublishTimeout: 5 * time.Second}, discard())
}

func runRelay(t *testing.T, r *outbox.Relay) (int, error) {
	t.Helper()
	n, err := r.RunOnce(context.Background())
	if err != nil && strings.Contains(err.Error(), "not implemented") {
		t.Fatalf("relay: %v: the ledger's outbox store is not written yet (see PILOT.md)", err)
	}
	return n, err
}

// customersHandler returns the handler of customers.events and fails the
// test at once while it is still the stub.
func customersHandler(t *testing.T, svc *app.Service) *app.CustomerEvents {
	t.Helper()
	h := svc.Customers()
	if _, err := h.HandleEvent(context.Background(), app.Message{}); err != nil && strings.Contains(err.Error(), "not implemented") {
		t.Fatalf("%v (see PILOT.md)", err)
	}
	return h
}

func welcomes(t *testing.T, e *notificationsEnv, account string) int {
	t.Helper()
	id, err := uuid.Parse(account)
	if err != nil {
		t.Fatal(err)
	}
	list, err := e.svc.Notifications(context.Background(), id, 50)
	if err != nil {
		t.Fatal(err)
	}
	n := 0
	for _, x := range list {
		if string(x.Kind) == welcomeKind {
			n++
		}
	}
	return n
}

func customerRecord(eventID, customerID, accountID uuid.UUID, schemaVersion int) *kgo.Record {
	body := fmt.Sprintf(`{"id":%q,"type":"customer.created","schema_version":%d,"occurred_at":"2026-05-01T09:00:00Z",`+
		`"customer":{"id":%q,"name":"Clover Hayfield","account_id":%q,"currency":"EUR"}}`,
		eventID, schemaVersion, customerID, accountID)
	return &kgo.Record{Key: []byte(customerID.String()), Value: []byte(body), Headers: []kgo.RecordHeader{
		{Key: eventsv1.HeaderEventID, Value: []byte(eventID.String())},
		{Key: eventsv1.HeaderEventType, Value: []byte("customer.created")},
	}}
}

// Kata 1: the schema of the ledger. A customers table, an optional link from
// an account to its customer, so that the previous binary still opens
// accounts during a rolling deploy, and an outbox of the same shape as the
// transfers service's, which the shared relay reads.
func TestPilot2Step1Schema(t *testing.T) {
	newLedgerEnv(t)
	ctx := context.Background()
	columns := func(table string) map[string]string {
		rows, err := ledgerDB.Query(ctx, `SELECT column_name, is_nullable FROM information_schema.columns
			WHERE table_schema = current_schema() AND table_name = $1`, table)
		if err != nil {
			t.Fatal(err)
		}
		defer rows.Close()
		out := map[string]string{}
		for rows.Next() {
			var name, nullable string
			if err := rows.Scan(&name, &nullable); err != nil {
				t.Fatal(err)
			}
			out[name] = nullable
		}
		return out
	}

	if c := columns("customers"); len(c) == 0 {
		t.Error("no customers table in the ledger database")
	} else if _, ok := c["id"]; !ok {
		t.Errorf("customers has no id column: %v", c)
	}
	if nullable, ok := columns("accounts")["customer_id"]; !ok || nullable != "YES" {
		t.Errorf("accounts.customer_id: present %v, nullable %q; want a nullable link", ok, nullable)
	}
	if out := columns("outbox"); len(out) == 0 {
		t.Error("no outbox table in the ledger database")
	} else {
		for _, col := range []string{"id", "event_id", "aggregate_id", "type", "payload", "created_at", "published_at", "claimed_until"} {
			if _, ok := out[col]; !ok {
				t.Errorf("outbox has no %s column (the shape of the transfers outbox): %v", col, out)
			}
		}
	}

	// The previous binary's insert of an account, which does not know the
	// customer, still works.
	tx, err := ledgerDB.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if _, err := tx.Exec(ctx, `INSERT INTO accounts (id, name, currency, kind, posted_minor, held_minor,
		idempotency_key, request_hash, created_at, updated_at)
		VALUES ($1, 'old binary', 'EUR', 'customer', 0, 0, 'old:1', 'h', now(), now())`, uuid.New()); err != nil {
		t.Errorf("the previous binary's insert of an account fails: %v", err)
	}
}

// Kata 2: CreateCustomer. A customer, their first account with its deposit
// and one customer.created event in the outbox, keyed by the customer.
func TestPilot2Step2CreateCustomer(t *testing.T) {
	e := newCustomersLedger(t)
	resp, err := e.createCustomer("onboard:1", "Clover Hayfield", "EUR", 500)
	mustCreate(t, "CreateCustomer", err)

	c, a := resp.GetCustomer(), resp.GetAccount()
	if _, err := uuid.Parse(c.GetId()); err != nil || c.GetName() != "Clover Hayfield" {
		t.Fatalf("customer %v", c)
	}
	if a.GetCustomerId() != c.GetId() || a.GetCurrency() != "EUR" || a.GetPostedMinor() != 500 ||
		a.GetKind() != ledgerv1.AccountKind_ACCOUNT_KIND_CUSTOMER {
		t.Fatalf("account %v: want the customer's EUR account with 500 posted", a)
	}
	if n := count(t, ledgerDB, `SELECT count(*) FROM customers`); n != 1 {
		t.Errorf("%d customers, want 1", n)
	}
	if n := count(t, ledgerDB, `SELECT count(*) FROM accounts WHERE customer_id = $1`, c.GetId()); n != 1 {
		t.Errorf("%d accounts linked to the customer, want 1", n)
	}
	var (
		eventID, aggregateID uuid.UUID
		typ                  string
		payload              []byte
	)
	if err := ledgerDB.QueryRow(context.Background(),
		`SELECT event_id, aggregate_id, type, payload::text FROM outbox`).Scan(&eventID, &aggregateID, &typ, &payload); err != nil {
		t.Fatalf("one outbox event expected: %v", err)
	}
	if aggregateID.String() != c.GetId() || typ != "customer.created" {
		t.Errorf("outbox event: aggregate %s, type %q; want the customer and customer.created", aggregateID, typ)
	}
	if ev := checkEventBody(t, "outbox payload", payload, resp); ev.ID != eventID.String() {
		t.Errorf("payload id %s, outbox event_id %s: one event, one id", ev.ID, eventID)
	}
	checkLedgerBooks(t, 500)
}

// Kata 2: a replay returns the same customer and account and records no
// second event; the key with another request, or a malformed request, is
// refused and leaves nothing.
func TestPilot2Step2Replay(t *testing.T) {
	e := newCustomersLedger(t)
	first, err := e.createCustomer("onboard:1", "Clover Hayfield", "EUR", 500)
	mustCreate(t, "first call", err)

	_, err = e.createCustomer("onboard:1", "Clover Hayfield", "EUR", 500)
	st, _ := status.FromError(err)
	if st.Code() != codes.AlreadyExists {
		t.Fatalf("replay: code %s (%q), want AlreadyExists", st.Code(), st.Message())
	}
	var orig *ledgerv1.CreateCustomerResponse
	for _, d := range st.Details() {
		if r, ok := d.(*ledgerv1.CreateCustomerResponse); ok {
			orig = r
		}
	}
	if orig.GetCustomer().GetId() != first.GetCustomer().GetId() || orig.GetAccount().GetId() != first.GetAccount().GetId() {
		t.Fatalf("replay attached %v, want the first customer and account", orig)
	}

	_, err = e.createCustomer("onboard:1", "Clover Hayfield", "EUR", 600)
	wantRefusal(t, "the same key with another deposit", err, codes.InvalidArgument, ledgerv1.ErrorReason_IDEMPOTENCY_KEY_REUSED)
	for _, c := range []struct{ name, customer, currency string }{
		{"no name", "", "EUR"},
		{"malformed currency", "Pip Sugarmane", "eur"},
	} {
		_, err := e.createCustomer("refused:"+c.name, c.customer, c.currency, 0)
		wantRefusal(t, c.name, err, codes.InvalidArgument, ledgerv1.ErrorReason_ERROR_REASON_UNSPECIFIED)
	}

	if n := count(t, ledgerDB, `SELECT count(*) FROM customers`); n != 1 {
		t.Errorf("%d customers, want 1", n)
	}
	if n := count(t, ledgerDB, `SELECT count(*) FROM accounts WHERE kind = 'customer'`); n != 1 {
		t.Errorf("%d customer accounts, want 1", n)
	}
	if n := count(t, ledgerDB, `SELECT count(*) FROM outbox`); n != 1 {
		t.Errorf("%d outbox events, want 1: a replay records nothing", n)
	}
	checkLedgerBooks(t, 500)
}

// Kata 2: all or nothing. The outbox refuses the event of one customer (a
// trigger of the test); then there is no customer, no account, no deposit
// and no event: they are one transaction.
func TestPilot2Step2AllOrNothing(t *testing.T) {
	e := newCustomersLedger(t)
	ctx := context.Background()
	for _, stmt := range []string{
		`CREATE OR REPLACE FUNCTION pilot_refuse_event() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN
			IF NEW.payload::text LIKE '%Refuse Me%' THEN
				RAISE EXCEPTION 'pilot test: the outbox refuses this event';
			END IF;
			RETURN NEW;
		END $$`,
		`CREATE TRIGGER pilot_refuse_event BEFORE INSERT ON outbox FOR EACH ROW EXECUTE FUNCTION pilot_refuse_event()`,
	} {
		if _, err := ledgerDB.Exec(ctx, stmt); err != nil {
			t.Fatal(err)
		}
	}
	t.Cleanup(func() {
		_, _ = ledgerDB.Exec(context.Background(), `DROP TRIGGER IF EXISTS pilot_refuse_event ON outbox`)
	})

	_, err := e.createCustomer("onboard:refused", "Refuse Me", "EUR", 700)
	if status.Code(err) == codes.Unimplemented {
		mustCreate(t, "CreateCustomer", err)
	}
	if err == nil {
		t.Fatal("CreateCustomer succeeded although its event could not be recorded")
	}
	if n := count(t, ledgerDB, `SELECT count(*) FROM customers`); n != 0 {
		t.Errorf("%d customers left behind", n)
	}
	if n := count(t, ledgerDB, `SELECT count(*) FROM accounts WHERE kind = 'customer'`); n != 0 {
		t.Errorf("%d accounts left behind", n)
	}
	if n := count(t, ledgerDB, `SELECT count(*) FROM transactions`); n != 0 {
		t.Errorf("%d deposits left behind", n)
	}
	if n := count(t, ledgerDB, `SELECT count(*) FROM outbox`); n != 0 {
		t.Errorf("%d events left behind", n)
	}
}

// Kata 3: the relay. The event goes to Kafka keyed by the customer id, with
// the event id and type in headers; it is marked, so the next batch is
// empty; an event published but not marked is published again under the
// same id once its lease expires.
func TestPilot2Step3RelayPublishes(t *testing.T) {
	e := newCustomersLedger(t)
	topic := newTopic(t, 3)
	store := ledgerpg.NewOutbox(txctx.New(ledgerDB))

	resp, err := e.createCustomer("onboard:1", "Clover Hayfield", "EUR", 0)
	mustCreate(t, "CreateCustomer", err)
	if n, err := runRelay(t, newCustomersRelay(t, store, topic, e.clock)); err != nil || n != 1 {
		t.Fatalf("relay published %d, %v; want 1", n, err)
	}
	if n, err := runRelay(t, newCustomersRelay(t, store, topic, e.clock)); err != nil || n != 0 {
		t.Fatalf("second batch published %d, %v; want 0: the event must be marked", n, err)
	}
	rec := readAll(t, topic, 1)[0]
	ev := checkEventBody(t, "record", rec.Value, resp)
	if string(rec.Key) != resp.GetCustomer().GetId() || header(rec, eventsv1.HeaderEventID) != ev.ID ||
		header(rec, eventsv1.HeaderEventType) != "customer.created" {
		t.Fatalf("record key %s, headers %v; want the customer id, the event id and customer.created", rec.Key, rec.Headers)
	}

	// At least once: published, then the mark is lost.
	if _, err := e.createCustomer("onboard:2", "Pip Sugarmane", "EUR", 0); err != nil {
		t.Fatal(err)
	}
	if _, err := runRelay(t, newCustomersRelay(t, failingMark{store}, topic, e.clock)); err == nil {
		t.Fatal("want the mark error")
	}
	if n, _ := runRelay(t, newCustomersRelay(t, store, topic, e.clock)); n != 0 {
		t.Fatal("the event is leased: nothing to publish until the lease expires")
	}
	e.clock.Advance(2 * time.Minute)
	if n, err := runRelay(t, newCustomersRelay(t, store, topic, e.clock)); err != nil || n != 1 {
		t.Fatalf("after the lease: %d, %v; want 1", n, err)
	}
	seen := map[string]int{}
	for _, r := range readAll(t, topic, 3) {
		seen[header(r, eventsv1.HeaderEventID)]++
	}
	if len(seen) != 2 || seen[ev.ID] != 1 {
		t.Fatalf("event ids on the topic %v: want the first event once and the second, republished, twice under one id", seen)
	}
}

// Kata 3: the whole way in one process. A customer is created, the relay
// publishes the event twice (the mark was lost), and the consumer of
// customers.events stores one welcome notification for the new account.
func TestPilot2Step3CustomerGetsOneWelcome(t *testing.T) {
	ledgerEnv := newCustomersLedger(t)
	notes := newNotificationsEnv(t)
	h := customersHandler(t, notes.svc)
	store := ledgerpg.NewOutbox(txctx.New(ledgerDB))

	resp, err := ledgerEnv.createCustomer("onboard:1", "Clover Hayfield", "EUR", 0)
	mustCreate(t, "CreateCustomer", err)
	if _, err := runRelay(t, newCustomersRelay(t, failingMark{store}, notes.topic, ledgerEnv.clock)); err == nil {
		t.Fatal("want the mark error")
	}
	ledgerEnv.clock.Advance(2 * time.Minute)
	if n, err := runRelay(t, newCustomersRelay(t, store, notes.topic, ledgerEnv.clock)); err != nil || n != 1 {
		t.Fatalf("republish: %d, %v", n, err)
	}

	outcomes := notes.consume(t, h, 2)
	if outcomes[0] != app.OutcomeStored || outcomes[1] != app.OutcomeDuplicate {
		t.Fatalf("outcomes %v, want stored then duplicate", outcomes)
	}
	if n := welcomes(t, notes, resp.GetAccount().GetId()); n != 1 {
		t.Fatalf("%d welcome notifications for the new account, want 1", n)
	}
	if lag := notes.lag(t); lag != 0 {
		t.Fatalf("lag = %d, want 0", lag)
	}
}

// Kata 3: a record that is not an event, and an event of a schema version
// this consumer does not know, go to the dead-letter topic after their
// retries; the good event behind them on the same partition is stored.
func TestPilot2Step3PoisonGoesToTheDLQ(t *testing.T) {
	e := newNotificationsEnv(t)
	h := customersHandler(t, e.svc)
	customer, account := uuid.New(), uuid.New()
	garbage := customerRecord(uuid.New(), customer, account, 1)
	garbage.Value = []byte("this is not an event")
	e.produce(t, garbage, customerRecord(uuid.New(), customer, account, 2), customerRecord(uuid.New(), customer, account, 1))

	if out := e.consume(t, h, 1); out[0] != app.OutcomeStored {
		t.Fatalf("outcomes %v", out)
	}
	if dlq := readAll(t, e.dlq, 2); len(dlq) != 2 {
		t.Fatalf("%d dead letters, want 2", len(dlq))
	}
	if n := welcomes(t, e, account.String()); n != 1 {
		t.Fatalf("%d welcome notifications, want 1", n)
	}
	if lag := e.lag(t); lag != 0 {
		t.Fatalf("lag = %d: dead-lettered records are committed too", lag)
	}
}

// Kata 3: while the database fails, the event is retried, not dropped and
// not dead-lettered: a failure of the database is not a property of the
// event. When the database is back, the welcome is stored once.
func TestPilot2Step3DatabaseFailureIsRetried(t *testing.T) {
	e := newNotificationsEnv(t)
	h := customersHandler(t, e.svc)
	ctx := context.Background()
	for _, stmt := range []string{
		`CREATE TABLE IF NOT EXISTS pilot_fail (on_ boolean)`,
		`TRUNCATE pilot_fail`,
		`INSERT INTO pilot_fail VALUES (true)`,
		`CREATE SEQUENCE IF NOT EXISTS pilot_tries`,
		`CREATE OR REPLACE FUNCTION pilot_fail_insert() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN
			IF EXISTS (SELECT 1 FROM pilot_fail) THEN
				PERFORM nextval('pilot_tries');
				RAISE EXCEPTION 'pilot test: the database is failing' USING ERRCODE = '40001';
			END IF;
			RETURN NEW;
		END $$`,
		`CREATE TRIGGER pilot_fail_insert BEFORE INSERT ON notifications FOR EACH ROW EXECUTE FUNCTION pilot_fail_insert()`,
	} {
		if _, err := notificationsDB.Exec(ctx, stmt); err != nil {
			t.Fatal(err)
		}
	}
	t.Cleanup(func() {
		_, _ = notificationsDB.Exec(context.Background(), `DROP TRIGGER IF EXISTS pilot_fail_insert ON notifications`)
		_, _ = notificationsDB.Exec(context.Background(), `DROP TABLE IF EXISTS pilot_fail`)
	})
	var start int64
	if err := notificationsDB.QueryRow(ctx, `SELECT last_value FROM pilot_tries`).Scan(&start); err != nil {
		t.Fatal(err)
	}

	account := uuid.New()
	e.produce(t, customerRecord(uuid.New(), uuid.New(), account, 1))
	go func() {
		// Let the consumer fail more often than MaxAttempts (3): a poison
		// event would be in the dead-letter topic by then.
		deadline := time.Now().Add(30 * time.Second)
		for time.Now().Before(deadline) {
			var now int64
			if err := notificationsDB.QueryRow(context.Background(), `SELECT last_value FROM pilot_tries`).Scan(&now); err == nil && now-start >= 5 {
				break
			}
			time.Sleep(20 * time.Millisecond)
		}
		_, _ = notificationsDB.Exec(context.Background(), `TRUNCATE pilot_fail`)
	}()

	if out := e.consume(t, h, 1); out[0] != app.OutcomeStored {
		t.Fatalf("outcomes %v", out)
	}
	if n := welcomes(t, e, account.String()); n != 1 {
		t.Fatalf("%d welcome notifications, want 1", n)
	}
	ends, err := kadm.NewClient(newKafkaClient(t)).ListEndOffsets(ctx, e.dlq)
	if err != nil {
		t.Fatal(err)
	}
	var dead int64
	ends.Each(func(o kadm.ListedOffset) { dead += o.Offset })
	if dead != 0 {
		t.Fatalf("dead-letter topic has %d records, want 0: a database failure is not poison", dead)
	}
}
