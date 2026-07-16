package testutil

import (
	"context"
	"sync"
	"time"

	"github.com/ducmanhto/webhook-reliability-platform/internal/domain"
	"github.com/ducmanhto/webhook-reliability-platform/internal/store"
)

type FakeStore struct {
	mu sync.Mutex

	APIKeys             map[string]domain.APIKeyRecord
	Customers           map[string]domain.Customer
	EndpointsByID       map[string]domain.Endpoint
	EndpointsByCustomer map[string][]string
	EventsByID          map[string]domain.Event
	DeliveriesByID      map[string]domain.Delivery
	DeliveriesByEvent   map[string][]string
	AttemptsByDelivery  map[string][]domain.DeliveryAttempt
	Outboxes            []domain.OutboxItem
	RateCounters        map[string]int
	Idempotency         map[string]string
	MarkedOutbox        []string

	FailCreateDeliveryWithOutbox error
	FailListEndpoints            error
}

func NewFakeStore() *FakeStore {
	return &FakeStore{
		APIKeys:             map[string]domain.APIKeyRecord{},
		Customers:           map[string]domain.Customer{},
		EndpointsByID:       map[string]domain.Endpoint{},
		EndpointsByCustomer: map[string][]string{},
		EventsByID:          map[string]domain.Event{},
		DeliveriesByID:      map[string]domain.Delivery{},
		DeliveriesByEvent:   map[string][]string{},
		AttemptsByDelivery:  map[string][]domain.DeliveryAttempt{},
		Outboxes:            []domain.OutboxItem{},
		RateCounters:        map[string]int{},
		Idempotency:         map[string]string{},
		MarkedOutbox:        []string{},
	}
}

func (f *FakeStore) PutAPIKey(hash string, record domain.APIKeyRecord) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.APIKeys[hash] = record
}

func (f *FakeStore) PutEndpoint(ep domain.Endpoint) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.putEndpointLocked(ep)
}

func (f *FakeStore) PutEvent(ev domain.Event) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.EventsByID[ev.EventID] = ev
}

func (f *FakeStore) PutDelivery(d domain.Delivery) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.putDeliveryLocked(d)
}

func (f *FakeStore) GetCustomerByAPIKeyHash(ctx context.Context, hash string) (domain.APIKeyRecord, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	record, ok := f.APIKeys[hash]
	if !ok {
		return domain.APIKeyRecord{}, store.ErrNotFound
	}
	return record, nil
}

func (f *FakeStore) CreateCustomer(ctx context.Context, cust domain.Customer, key domain.APIKeyRecord) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.Customers[cust.CustomerID] = cust
	f.APIKeys[key.PK[len("APIKEY#"):]] = key
	return nil
}

func (f *FakeStore) CreateEndpoint(ctx context.Context, ep domain.Endpoint) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.putEndpointLocked(ep)
	return nil
}

func (f *FakeStore) putEndpointLocked(ep domain.Endpoint) {
	f.EndpointsByID[ep.EndpointID] = ep
	ids := f.EndpointsByCustomer[ep.CustomerID]
	for _, id := range ids {
		if id == ep.EndpointID {
			return
		}
	}
	f.EndpointsByCustomer[ep.CustomerID] = append(ids, ep.EndpointID)
}

func (f *FakeStore) ListEndpoints(ctx context.Context, customerID string) ([]domain.Endpoint, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.FailListEndpoints != nil {
		return nil, f.FailListEndpoints
	}
	var endpoints []domain.Endpoint
	for _, id := range f.EndpointsByCustomer[customerID] {
		ep := f.EndpointsByID[id]
		if ep.DeletedAt == nil {
			endpoints = append(endpoints, ep)
		}
	}
	return endpoints, nil
}

func (f *FakeStore) GetEndpoint(ctx context.Context, endpointID string) (domain.Endpoint, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	ep, ok := f.EndpointsByID[endpointID]
	if !ok || ep.DeletedAt != nil {
		return domain.Endpoint{}, store.ErrNotFound
	}
	return ep, nil
}

func (f *FakeStore) DeleteEndpoint(ctx context.Context, endpointID string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	ep, ok := f.EndpointsByID[endpointID]
	if !ok || ep.DeletedAt != nil {
		return store.ErrNotFound
	}
	now := time.Now().UTC()
	ep.DeletedAt = &now
	f.EndpointsByID[endpointID] = ep
	return nil
}

func (f *FakeStore) CreateEventIdempotently(ctx context.Context, event domain.Event, idempotencyHash string, expiresAt time.Time) (string, bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	key := event.CustomerID + ":" + idempotencyHash
	if existing, ok := f.Idempotency[key]; ok {
		return existing, false, nil
	}
	f.Idempotency[key] = event.EventID
	f.EventsByID[event.EventID] = event
	return event.EventID, true, nil
}

func (f *FakeStore) GetEvent(ctx context.Context, eventID string) (domain.Event, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	ev, ok := f.EventsByID[eventID]
	if !ok {
		return domain.Event{}, store.ErrNotFound
	}
	return ev, nil
}

func (f *FakeStore) CreateDeliveryWithOutbox(ctx context.Context, delivery domain.Delivery, outbox domain.OutboxItem) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.FailCreateDeliveryWithOutbox != nil {
		return f.FailCreateDeliveryWithOutbox
	}
	f.putDeliveryLocked(delivery)
	f.Outboxes = append(f.Outboxes, outbox)
	return nil
}

func (f *FakeStore) putDeliveryLocked(d domain.Delivery) {
	f.DeliveriesByID[d.DeliveryID] = d
	ids := f.DeliveriesByEvent[d.EventID]
	for _, id := range ids {
		if id == d.DeliveryID {
			return
		}
	}
	f.DeliveriesByEvent[d.EventID] = append(ids, d.DeliveryID)
}

func (f *FakeStore) GetDelivery(ctx context.Context, deliveryID string) (domain.Delivery, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	d, ok := f.DeliveriesByID[deliveryID]
	if !ok {
		return domain.Delivery{}, store.ErrNotFound
	}
	return d, nil
}

func (f *FakeStore) ListDeliveriesForEvent(ctx context.Context, eventID string) ([]domain.Delivery, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	var deliveries []domain.Delivery
	for _, id := range f.DeliveriesByEvent[eventID] {
		deliveries = append(deliveries, f.DeliveriesByID[id])
	}
	return deliveries, nil
}

func (f *FakeStore) AcquireDeliveryAttempt(ctx context.Context, deliveryID string, attempt int, leaseDuration time.Duration) (bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	d, ok := f.DeliveriesByID[deliveryID]
	if !ok {
		return false, store.ErrNotFound
	}
	if d.AttemptCount >= attempt {
		return false, nil
	}
	until := time.Now().UTC().Add(leaseDuration)
	d.AttemptCount = attempt
	d.Status = domain.DeliveryDelivering
	d.LeaseUntil = &until
	d.UpdatedAt = domain.NowString(time.Now().UTC())
	f.DeliveriesByID[deliveryID] = d
	return true, nil
}

func (f *FakeStore) SaveSuccessfulAttempt(ctx context.Context, delivery domain.Delivery, attempt domain.DeliveryAttempt) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.addAttemptLocked(attempt)
	f.DeliveriesByID[delivery.DeliveryID] = delivery
	return nil
}

func (f *FakeStore) SaveFailedAttemptWithRetry(ctx context.Context, delivery domain.Delivery, attempt domain.DeliveryAttempt, nextOutbox *domain.OutboxItem) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.addAttemptLocked(attempt)
	f.DeliveriesByID[delivery.DeliveryID] = delivery
	if nextOutbox != nil {
		f.Outboxes = append(f.Outboxes, *nextOutbox)
	}
	return nil
}

func (f *FakeStore) addAttemptLocked(attempt domain.DeliveryAttempt) {
	attempts := f.AttemptsByDelivery[attempt.DeliveryID]
	for _, existing := range attempts {
		if existing.Attempt == attempt.Attempt {
			return
		}
	}
	f.AttemptsByDelivery[attempt.DeliveryID] = append(attempts, attempt)
}

func (f *FakeStore) ListAttempts(ctx context.Context, deliveryID string) ([]domain.DeliveryAttempt, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	attempts := append([]domain.DeliveryAttempt(nil), f.AttemptsByDelivery[deliveryID]...)
	return attempts, nil
}

func (f *FakeStore) IncrementReplay(ctx context.Context, deliveryID string, outbox domain.OutboxItem) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	d, ok := f.DeliveriesByID[deliveryID]
	if !ok {
		return store.ErrNotFound
	}
	d.ReplayCount++
	d.Status = domain.DeliveryQueued
	d.UpdatedAt = domain.NowString(time.Now().UTC())
	f.DeliveriesByID[deliveryID] = d
	f.Outboxes = append(f.Outboxes, outbox)
	return nil
}

func (f *FakeStore) IncrementRateLimit(ctx context.Context, customerID, window string, limit int) (bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	key := customerID + ":" + window
	if f.RateCounters[key] >= limit {
		return false, nil
	}
	f.RateCounters[key]++
	return true, nil
}

func (f *FakeStore) MarkOutboxSent(ctx context.Context, pk, sk string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.MarkedOutbox = append(f.MarkedOutbox, pk+"|"+sk)
	for i := range f.Outboxes {
		if f.Outboxes[i].PK == pk && f.Outboxes[i].SK == sk && f.Outboxes[i].Status == "PENDING" {
			f.Outboxes[i].Status = "SENT"
			return nil
		}
	}
	return nil
}
