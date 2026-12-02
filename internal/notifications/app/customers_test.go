package app

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"

	customersv1 "github.com/aleksbeloushkin-srb/pinkponies-bank/api/events/customers/v1"
	"github.com/aleksbeloushkin-srb/pinkponies-bank/internal/notifications"
)

func customerCreated() (customersv1.CustomerEvent, Message) {
	e := customersv1.CustomerEvent{
		ID: uuid.New(), Type: customersv1.CustomerCreated, SchemaVersion: 1, OccurredAt: time.Unix(5, 0).UTC(),
		Customer: customersv1.Customer{ID: uuid.New(), Name: "Clover Hayfield", AccountID: uuid.New(), Currency: "EUR"},
	}
	body, _ := customersv1.Encode(e)
	return e, Message{Topic: customersv1.TopicCustomers, Key: []byte(e.Customer.ID.String()), Value: body, EventID: e.ID.String()}
}

// One welcome per new customer, on their first account, whatever the
// number of deliveries of the event.
func TestCustomerEventWelcomesOnce(t *testing.T) {
	store := newMemStore()
	svc, m := newService(store, &flakyChannel{name: "log"}, &flakyChannel{name: "webhook"})
	e, msg := customerCreated()

	if out, err := svc.Customers().HandleEvent(context.Background(), msg); err != nil || out != OutcomeStored {
		t.Fatalf("first = %q, %v", out, err)
	}
	if out, err := svc.Customers().HandleEvent(context.Background(), msg); err != nil || out != OutcomeDuplicate {
		t.Fatalf("second = %q, %v", out, err)
	}
	if len(store.notes) != 1 || len(store.tasks) != 2 || m.created != 1 {
		t.Fatalf("notes %d, delivery tasks %d, counted %d; want 1, 2 and 1", len(store.notes), len(store.tasks), m.created)
	}
	for _, n := range store.notes {
		if n.Kind != notifications.KindWelcome || n.AccountID != e.Customer.AccountID || n.TransferID != uuid.Nil {
			t.Fatalf("notification = %+v", n)
		}
	}
}

func TestCustomerEventPoison(t *testing.T) {
	store := newMemStore()
	svc, _ := newService(store, &flakyChannel{name: "log"})
	e, msg := customerCreated()
	v2 := e
	v2.SchemaVersion = 2
	body2 := []byte(`{"id":"` + v2.ID.String() + `","type":"customer.created","schema_version":2}`)
	wrongKey := msg
	wrongKey.Key = []byte(uuid.NewString())
	for name, m := range map[string]Message{
		"not json":           {Value: []byte("x")},
		"unknown version":    {Value: body2},
		"key not a customer": wrongKey,
	} {
		if _, err := svc.Customers().HandleEvent(context.Background(), m); !errors.Is(err, notifications.ErrInvalidEvent) {
			t.Errorf("%s: err = %v, want ErrInvalidEvent", name, err)
		}
	}
	if len(store.notes) != 0 {
		t.Fatalf("%d notes from poison", len(store.notes))
	}
}
