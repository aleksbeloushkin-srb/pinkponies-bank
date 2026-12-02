package app

import (
	"context"
	"errors"
)

// CustomerEvents is the handler of the customers.events topic: pilot 2
// writes it (see PILOT.md). The given tests reach it through
// Service.Customers and call HandleEvent, the consumer's Handler method, so
// keep those two names and signatures; everything inside is yours.
type CustomerEvents struct{}

// Customers returns the handler of the customers.events topic.
func (s *Service) Customers() *CustomerEvents {
	return &CustomerEvents{}
}

var errCustomersNotImplemented = errors.New("pilot 2: the customers.events handler is not implemented yet")

// HandleEvent handles one customers.events message.
func (h *CustomerEvents) HandleEvent(context.Context, Message) (string, error) {
	return "", errCustomersNotImplemented
}
