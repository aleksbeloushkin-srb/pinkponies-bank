package app

import (
	"context"
	"errors"
	"fmt"

	customersv1 "github.com/aleksbeloushkin-srb/pinkponies-bank/api/events/customers/v1"
	"github.com/aleksbeloushkin-srb/pinkponies-bank/internal/notifications"
)

// CustomerEvents turns the customers.events topic into welcome
// notifications, exactly once per event id, with the same deduplication
// and delivery as the transfer events. It is the consumer's handler for
// that topic; a consumer group of its own reads it.
type CustomerEvents struct {
	s *Service
}

// Customers returns the handler of the customers.events topic.
func (s *Service) Customers() *CustomerEvents {
	return &CustomerEvents{s: s}
}

// HandleEvent handles one customers.events message. A message that breaks
// the contract, including a schema version this binary does not know, is
// notifications.ErrInvalidEvent and ends in the dead-letter topic; an event
// of a type it does not know is skipped.
func (h *CustomerEvents) HandleEvent(ctx context.Context, m Message) (string, error) {
	e, err := customersv1.Decode(m.Value)
	if errors.Is(err, customersv1.ErrUnknownType) {
		h.s.log.DebugContext(ctx, "customer event of an unknown type skipped", "topic", m.Topic, "partition", m.Partition, "offset", m.Offset, "err", err)
		return OutcomeIgnored, nil
	}
	if err != nil {
		return "", fmt.Errorf("%w: %w", notifications.ErrInvalidEvent, err)
	}
	if m.EventID != "" && m.EventID != e.ID.String() {
		return "", fmt.Errorf("%w: header event id %q, body %s", notifications.ErrInvalidEvent, m.EventID, e.ID)
	}
	if len(m.Key) > 0 && string(m.Key) != e.Customer.ID.String() {
		// The key keeps a customer's events on one partition, in order.
		return "", fmt.Errorf("%w: key %q is not the customer id", notifications.ErrInvalidEvent, m.Key)
	}
	notes, err := notifications.ForCustomerEvent(e, h.s.newID, h.s.clock.Now())
	if err != nil {
		return "", err
	}
	outcome, err := h.s.storeOnce(ctx, ProcessedEvent{
		EventID: e.ID, Type: string(e.Type), Topic: m.Topic, Partition: m.Partition, Offset: m.Offset,
	}, notes)
	if err != nil {
		return "", err
	}
	h.s.log.DebugContext(ctx, "customer event handled", "event_id", e.ID, "type", e.Type, "outcome", outcome)
	return outcome, nil
}
