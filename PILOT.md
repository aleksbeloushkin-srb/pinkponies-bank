# Pilot: a change in an unfamiliar codebase

Two new features for Pinkponies Bank, built the way this codebase builds
things. You did not write this bank: the work is to find where its decisions
live, follow its recipes in [`docs/EXTENDING.md`](docs/EXTENDING.md), extend
its tests and keep its guarantees.

| | Pilot 1 | Pilot 2 |
| --- | --- | --- |
| Feature | an instant transfer between two customer accounts in the ledger | a new customer with a first account and a `customer.created` event through an outbox |
| Touches | migration, use case, store, gRPC, tests | migration, event contract, use case, outbox, relay, a consumer in another service, e2e |
| Time | ≈ 4 h | ≈ 5 h |

Each pilot has a reference solution in a branch of its own. Open it only after
your own tests of that pilot are green:

```bash
git diff origin/pilot/start origin/pilot/solution-1      # the work of pilot 1
git diff origin/pilot/solution-1 origin/pilot/solution   # the work of pilot 2
```

## How to work

1. Work in a branch of your own. In a fork, copy all branches, not only
   `main`. Do not merge the reference branches.

   ```bash
   git clone https://github.com/aleksbeloushkin-srb/pinkponies-bank.git
   cd pinkponies-bank
   git switch --no-track -c my-pilot origin/pilot/start
   ```
2. Before any change, run the existing suites once, so that image downloads
   and environment problems do not eat the first kata:

   ```bash
   make test
   make test-integration      # Docker: PostgreSQL and Redpanda via testcontainers
   make lint
   ```

   If `make lint` fails with `export data version … is greater than maximum
   supported version`, your Go is newer than the pinned staticcheck. Run lint
   on the Go it was made for: `GOTOOLCHAIN=go1.27.3 make lint`.
3. Pick a path:
   - **Katas (default).** Each kata turns on one group of the given tests.
     The katas grow: small steps in pilot 1, bigger ones in pilot 2, and a
     last variation done in one go.
   - **Whole.** Read the pilot, run its whole group, make it green.
4. Hints are folded under each kata. Open them one level at a time:
   level 1 says where to look in this codebase, level 2 which technique and
   why, level 3 the solution in words. There is no code in the hints.

The given tests talk to the ledger through its real gRPC server and check
what a client sees (codes, error reasons, replays) and the database behind
it. Name things inside the service as you like; the names the tests rely on
are given in the text.

Leave the pilot tests as they are. The bank's other tests are yours to change
together with the code: a new method of an interface or a new dependency of
the service has to reach the fakes and `newLedgerEnv` in
`test/integration/ledger_test.go`, or those tests break. If the group of the
next kata is already green, you have done it on the way: make sure you can say
why, and go on.

```bash
# one kata
go test -race -count=1 -tags "integration pilot" -run 'TestPilot1Step3' ./test/integration/...
# a whole pilot
go test -race -count=1 -tags "integration pilot" -run 'TestPilot1' ./test/integration/...
```

The `pilot` tag keeps these tests out of `make test-integration` and CI
until you run them on purpose.

## Pilot 1. Instant transfer between accounts

**Feature.** A new ledger operation `Transfer` moves an amount between two
customer accounts of one currency at once, as one balanced transaction,
without a hold and without a risk check. The saga in `transfers` keeps
working as it is; this is a direct move inside the ledger.

**Given.** The RPC `Transfer`, its messages and the transaction kind
`TRANSACTION_KIND_INTERNAL` in
[`api/proto/ledger/v1/ledger.proto`](api/proto/ledger/v1/ledger.proto), with
the generated code in `gen/ledger/v1` (no `buf` needed), and the tests in
[`test/integration/pilot_transfer_test.go`](test/integration/pilot_transfer_test.go).
Until you write a handler, every call answers `Unimplemented`.

**Rules the tests check.**

- A transfer moves money between two different customer accounts in the
  request's currency; an amount must be positive.
- Refusals use the error model of
  [`ledger.proto`](api/proto/ledger/v1/ledger.proto): a malformed request is
  `InvalidArgument`, a missing account `NotFound` with `ACCOUNT_NOT_FOUND`,
  too little money `FailedPrecondition` with `INSUFFICIENT_FUNDS`, a
  currency that does not fit `FailedPrecondition` with `CURRENCY_MISMATCH`.
  A refusal leaves no transaction and no balance change.
- A repeated call with the same idempotency key and the same request is a
  replay: `AlreadyExists` with the original `TransferResponse` attached,
  even if the balances have changed since. The same key with another
  request, or a key that the capture of a hold has already used, is
  `InvalidArgument` with `IDEMPOTENCY_KEY_REUSED`.
- Transfers in opposite directions between the same accounts, at the same
  time, finish without a deadlock; concurrent calls with one key make one
  transaction.
- The migration keeps the previous version of the binary working during a
  rolling deploy.

### П1.1 Read and plan (≈ 60 min, no tests)

Read [`README.md`](README.md), [`docs/ARCHITECTURE.md`](docs/ARCHITECTURE.md),
[`docs/EXTENDING.md`](docs/EXTENDING.md) and, in `internal/ledger`, the hold
use cases, the journal and the PostgreSQL store. Write half a page: which
files you will touch, in which order, and which existing function each step
copies.

**Done when** the plan names a model function for every step.

<details><summary>Hint, level 1</summary>

`docs/EXTENDING.md`, section “A new ledger operation”, is the recipe. The
closest existing operation is the capture of a hold.
</details>

### П1.2 The migration (≈ 20 min)

Teach the `transactions` table the new kind and give it a `request_hash`
column: a replay check will need it later.

**Tests:** `-run 'TestPilot1Step2'`.
**Done when** the group is green and you can say why the previous binary
still works with your schema.

<details><summary>Hint, level 1</summary>

`internal/ledger/migrations/00001_init.sql` — the `transactions` table and
its checks; `docs/EXTENDING.md`, section “Versioning”.
</details>
<details><summary>Hint, level 2</summary>

Widen an existing check rather than replace it with something narrower, and
keep the check that ties a kind to a hold. A new column must accept the rows
that a binary which does not know it keeps inserting during the deploy.
</details>
<details><summary>Hint, level 3</summary>

Drop the kind check and add it back with three values. Add the request
fingerprint as a nullable text column. Make the down migration fail rather
than lose transfers of the new kind.
</details>

### П1.3 The path through (≈ 40 min)

Make one transfer work end to end: handler, use case, posting.

**Tests:** `-run 'TestPilot1Step3'`.
**Done when** the money moves, the transaction comes back as `INTERNAL`
without a hold, and the books balance.

<details><summary>Hint, level 1</summary>

`internal/ledger/grpcapi/server.go` (`CaptureHold`),
`internal/ledger/app/holds.go` (`CaptureHold`), `internal/ledger/journal.go`
(`Post`), `internal/ledger/grpcapi/convert.go`.
</details>
<details><summary>Hint, level 2</summary>

The handler parses ids and turns every error into a status in one place. The
use case runs in one database transaction, builds a balanced posting with
`Post`, stores it and saves both balances. A new transaction kind needs a
name in the domain and a mapping to the proto enum.
</details>
<details><summary>Hint, level 3</summary>

A new method on the service and on the handlers' `Service` interface; a new
kind constant; `Post` with two legs and no hold; insert the transaction and
save both accounts; answer with the converted transaction.
</details>

### П1.4 Refusals (≈ 25 min)

**Tests:** `-run 'TestPilot1Step4'`.
**Done when** every refusal has the right code and reason and leaves nothing
behind.

<details><summary>Hint, level 1</summary>

`internal/ledger/app/holds.go` (`checkTransferAccounts`),
`internal/ledger/hold.go` (`NewHold`), `internal/ledger/money.go`,
`internal/ledger/grpcapi/errors.go`.
</details>
<details><summary>Hint, level 2</summary>

Validate the request before the transaction, and reuse the checks of the
hold path so that the same mistake gets the same code. Before adding a row
to the error table, check which domain errors already have one.
</details>
<details><summary>Hint, level 3</summary>

Amount and “two different accounts” are validation errors raised before any
row is read; customer-only and currency come from the hold path's check;
funds come from `Post`; an unknown account comes from the row lock.
</details>

### П1.5 Idempotency (≈ 30 min)

**Tests:** `-run 'TestPilot1Step5'`.
**Done when** a replay returns the original transaction even after the
balance changed, and a reused key with another request is refused.

<details><summary>Hint, level 1</summary>

`internal/ledger/app/holds.go` (`PlaceHold`, `replayHold`, `CaptureHold`),
`internal/ledger/app/keys.go` (`requestHash`), `replayed` in
`internal/ledger/grpcapi/errors.go`.
</details>
<details><summary>Hint, level 2</summary>

Store a fingerprint of the request with the transaction. A replay must not
run the business checks again, so the key is looked up before them. All
kinds of transactions share one key space in the journal.
</details>
<details><summary>Hint, level 3</summary>

Hash the source, destination, amount and currency; store it with the
transaction; on a found key compare the hash: equal is a replay, different
is a conflict. The handler answers a replay with `AlreadyExists` and the
original response.
</details>

### П1.6 Concurrency (≈ 30 min)

**Tests:** `-run 'TestPilot1Step6'`.
**Done when** both tests are green three runs in a row (`-count=3`).

<details><summary>Hint, level 1</summary>

The package comment of `internal/ledger/app/service.go` (“Lock order”),
`LockAccounts` in `internal/ledger/postgres/store.go`, the comment on
`PlaceHold` about the lock and the key.
</details>
<details><summary>Hint, level 2</summary>

Two transfers that lock the same two rows in different orders can deadlock;
one documented order cannot. Two calls with one key that both look the key
up before either holds a lock can both miss it.
</details>
<details><summary>Hint, level 3</summary>

Lock both accounts with one call, which sorts by id, as the first statement
of the transaction; look the key up after the lock; then check and post.
</details>

### П1.7 Own tests, lint and the talk (≈ 30 min)

The recipe asks for two more things: the new operation in the random
invariant test and in the concurrency tests of the ledger. Add your own unit
tests of the use case on the fakes. If time is left, one more case is worth a
test: one key arrives at the same moment for two different pairs of accounts.

**Done when** `make test`, `make test-integration`, the pilot group and
`make lint` are green, and you can say in English, in two minutes: in which
order the rows are locked, where the key is looked up and why, and who
checks the balance — the code, the database or both.

<details><summary>Hint, level 1</summary>

`internal/ledger/app/invariant_test.go`, `internal/ledger/app/fakes_test.go`,
`test/integration/ledger_test.go`.
</details>
<details><summary>Hint, level 2</summary>

Add the transfer and a replay of an earlier transfer to the random mix; the
books must balance after every step. A concurrency test that mixes captures
and transfers shows that the two lock orders agree.
</details>

## Pilot 2. A customer with an account and an event

**Feature.** A new ledger operation `CreateCustomer`: in **one transaction** it creates a customer, opens their first account (with an optional deposit from the treasury, like `OpenAccount`) and records a `customer.created` event in the ledger's outbox. The shared relay publishes the event to `customers.events`; the notifications service reads the topic with a consumer group of its own and sends the new customer exactly one welcome notification — even when the event arrives twice.

**Given.**

- the relay and the Kafka publisher moved from `internal/transfers` to `internal/platform/outbox` and `internal/platform/kafkapub` (transfers uses them from there; its tests are green);
- `rpc CreateCustomer`, `message Customer`, and `Account.customer_id` in `api/proto/ledger/v1/ledger.proto`, with the generated code;
- the topics `customers.events` (3 partitions) and `customers.events.dlq` in `docker-compose.yml`;
- the tests `test/integration/pilot_customers_test.go` (`-tags "integration pilot"`);
- two seams the tests call from outside — keep their names and signatures, everything inside is yours:
  - `internal/ledger/postgres.NewOutbox(*txctx.Manager) *Outbox` with `Claim`, `MarkPublished`, `Release` (the relay's `outbox.Store`);
  - `internal/notifications/app.(*Service).Customers()` returning a handler with `HandleEvent(ctx, app.Message) (string, error)` (the consumer's `Handler`).

**Fixed by the tests**, because other services depend on them:

| What | Value |
| --- | --- |
| Event body | `{"id", "type": "customer.created", "schema_version": 1, "occurred_at", "customer": {"id", "name", "account_id", "currency"}}` |
| Record key | the customer id |
| Headers | `event-id`, `event-type` (as on `transfers.events`) |
| Outbox table of the ledger | the shape of the transfers outbox: `id`, `event_id`, `aggregate_id`, `type`, `payload`, `created_at`, `published_at`, `claimed_until` |
| Link from an account | nullable `accounts.customer_id` |
| Welcome notification kind | `customer_welcome` |

### П2.1 Migrations and the event contract (≈ 45 min)

A ledger migration: a `customers` table, a nullable `accounts.customer_id` referencing it, and the ledger's own `outbox` table. A contract package for `customers.events` in `api/events` with `Validate`, `Encode` and `Decode`, and its own unit tests (a golden body, validation cases, unknown fields ignored).

**Tests:** `-run 'TestPilot2Step1'` checks the migration; the contract is checked by your own tests.

**Done when** The step 1 test is green; your contract test pins the wire format with a golden body; you can say in one sentence why `customer_id` is nullable.

<details><summary>Hint, level 1</summary>

`internal/transfers/migrations/00001_init.sql` (the `outbox` table at the end) and your pilot 1 migration for the style of a ledger migration. `api/events/v1/events.go` and `events_test.go` are the model of a contract package: topic names, `SchemaVersion`, `Types`, `ErrInvalid`, `ErrUnknownType`, `TestGoldenBody`. `docs/EXTENDING.md`, «Versioning».
</details>

<details><summary>Hint, level 2</summary>

The previous binary keeps opening accounts during a rolling deploy and knows nothing of customers, so the link must accept NULL. Copy the outbox shape instead of inventing one: the shared relay and its `Store` already speak it. In the contract, decide what an unknown *schema version* means before you decide what an unknown *type* means: a type the consumer does not know is skipped (a producer may add one first), a version it does not know is poison and must end in the dead-letter topic — so check the version first.
</details>

### П2.2 The customer, the account and the event in one transaction, replays (≈ 90 min)

The use case `CreateCustomer` in `internal/ledger/app` and its gRPC handler: validate, then in one transaction insert the customer, open the first account by reusing `OpenAccount`'s logic, and record the event in the outbox. Idempotent by key: a replay returns the same customer and account and records nothing; the same key with another request is `IDEMPOTENCY_KEY_REUSED`. Unit tests on the fakes.

**Tests:** `-run 'TestPilot2Step2'`: the happy path with the outbox row and its payload, replays and refusals, and «all or nothing» — a trigger of the test makes the outbox refuse one event, and then nothing of that customer may remain.

**Done when** The step 2 tests and your unit tests are green under `-race`; `make test` is green (the architecture tests of the bank too); you can explain why the event is written in the same transaction and not after the commit.

<details><summary>Hint, level 1</summary>

`internal/ledger/app/accounts.go` — `OpenAccount` and `deposit`; `internal/ledger/postgres/store.go` — `InsertAccount` with `ON CONFLICT DO NOTHING`; `internal/transfers/postgres/outbox.go` — `Record` encodes the domain event with the contract at the boundary; `pkg/txctx` — what `Run` does when a transaction is already in `ctx`; `internal/ledger/app/fakes_test.go` — the in-memory store and how it rolls back.
</details>

<details><summary>Hint, level 2</summary>

Insert the customer row first with `ON CONFLICT (idempotency_key) DO NOTHING`: a concurrent call with the same key waits on the unique index until the first one commits and then reads its row — a replay, with no second account and no second event. Opening the account inside the same `Run` joins the transaction, so a failure anywhere rolls everything back. Derive the account's key from the customer's key, and treat «the account already existed» as a conflict. A new port for the outbox makes `NewService` require it — every place that builds the service (the binary, the fakes, the integration env) has to pass it. The bank's `internal/archtest` will tell you if a package imports something it should not.
</details>

### П2.3 The outbox store, the relay role, the consumer (≈ 120 min)

The ledger's outbox store (`Claim`, `MarkPublished`, `Release` — and the `Record` you started in P2.2); the relay as an optional part of `cmd/ledger` with its configuration, off by default; the handler of `customers.events` in notifications, with deduplication by event id in the same transaction as the notification, and a consumer of its own in `cmd/notifications` (its own group and dead-letter topic). A welcome is about no transfer, yet `transfer_id` is `NOT NULL` both in `processed_events` and in `notifications`, and the REST contract of the feed requires it. Decide what to do, and write the decision with its reason at the end of `PILOT.md`.

**Tests:** `-run 'TestPilot2Step3'`: the relay publishes keyed by the customer and marks the event, republishes an unmarked event under the same id after the lease; the whole way in one process ends in one welcome; poison and an unknown schema version go to the dead-letter topic; a failing database is retried, not dead-lettered and not committed. The group does not start the binaries: how `cmd/ledger` and `cmd/notifications` are put together is first seen in `make e2e`.

**Done when** The step 3 tests are green under `-race`; `make test-integration` and `make lint` are clean; the `transfer_id` decision is written; you can say in which order the services must be deployed and why.

<details><summary>Hint, level 1</summary>

`internal/transfers/postgres/outbox.go` (`Claim` in one statement, `MarkPublished`, `Release`, `Ready`), `cmd/transfers/main.go` and `config.go` — how the relay role is built and validated; `internal/notifications/app/service.go` — `HandleEvent`, `decode` and the transaction with `MarkProcessed`; `internal/notifications/consumer/consumer.go` — the package comment lists the rules; `cmd/notifications/main.go` — how the consumer is built; `test/integration/notifications_test.go` — `TestConsumerOffsetNotCommittedOnFailure`.
</details>

<details><summary>Hint, level 2</summary>

Reuse, don't copy: the shared relay and the shared consumer already do leases, ordering, retries and the dead-letter topic; your job is a `Store` and a `Handler`. In the handler, everything that is wrong with the *message* is `notifications.ErrInvalidEvent` (poison), everything that is wrong with the *world* (the database) is a plain error (retried until it works). Deduplicate by event id in the same transaction that stores the notification — otherwise a crash between the two either loses or doubles the welcome. Two consumers in one process register the same metric names: give the second one a prefix. For `processed_events`, weigh a table of your own against making `transfer_id` nullable with a compatible migration; think about what the *previous* notifications binary does when it reads a welcome row during a rolling deploy, and about switching the relay on only after every consumer is deployed.
</details>

### П2.4 The scenario in `make e2e`, the talk (≈ 45 min)

Switch the ledger relay on in `docker-compose.yml`. Add a scenario to `scripts/e2e.sh`: create a customer through the ledger's gRPC API (`grpcurl` in a container, the image `fullstorydev/grpcurl`, is enough), wait for exactly one `customer_welcome` in the new account's feed, replay the call and check it is `AlreadyExists` and changes nothing. Compare with the reference; talk 3 minutes in English: «Walk me through a change you made in an unfamiliar codebase».

**Tests:** `make e2e`.

**Done when** `make e2e` is green with your scenario; the comparison with the reference is written down (three differences and which one you would keep).

<details><summary>Hint, level 1</summary>

`scripts/e2e.sh` — `eventually`, `expect`, `sql`, and how the feed is read with `curl` and `jq`; the `ledger` service in `docker-compose.yml` publishes its gRPC port «for grpcurl and friends». `books_balanced` compares the customers' money with `customer_total`: a deposit of the new customer has to be added to it.
</details>

<details><summary>Hint, level 2</summary>

The ledger speaks gRPC only and has no reflection: give `grpcurl` the proto file. Running it as a container on the Docker host's network reaches the published port without installing anything. Check the outcome through the public feed, not through the database: that is what a client sees.
</details>

The katas of pilot 2 are bigger than those of pilot 1, and their hints stop at level 2.

## Last step: one change in one go

After pilot 2: allow an instant transfer only between accounts of one
customer. No katas and only one hint: think about where this rule belongs and
what an existing account without a customer means.

## Compare and tell

1. Compare each pilot with its reference branch and write down where you went
   another way and why.
2. Three differences between your own ledger from weeks 7–10 and this one:
   what the bank chose, what you chose, and why.
3. Say it in English, three minutes: “Walk me through a change you made in
   an unfamiliar codebase” — what you found, what you copied, where you
   departed from the model and why.

## Decisions of the reference solution

**`processed_events` in notifications.** Its `transfer_id` is `NOT NULL`,
because until now every event was about a transfer. The reference makes
`transfer_id` nullable in `processed_events` and `notifications` with a
compatible migration, and stores a welcome without a transfer; deduplication
and delivery go through one shared path. A table of its own for customer
events would have duplicated the links of notifications, deliveries and
tasks.

The price is the deploy order: the previous notifications binary cannot read
a welcome row without a transfer in a feed. So notifications goes first, and
the ledger's relay (`LEDGER_RELAY_ENABLED`, off by default) is switched on
only after every notifications instance runs the new version: until then no
`customer.created` event leaves the outbox, so no welcome row exists.
