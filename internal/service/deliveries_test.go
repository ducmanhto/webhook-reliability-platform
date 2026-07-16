package service

import (
	"context"
	"errors"
	"testing"

	"github.com/ducmanhto/webhook-reliability-platform/internal/domain"
	"github.com/ducmanhto/webhook-reliability-platform/internal/store"
	"github.com/ducmanhto/webhook-reliability-platform/internal/testutil"
)

func TestListDeliveriesForEventChecksCustomerOwnership(t *testing.T) {
	fs := deliveryServiceFixture()
	svc := NewDeliveryService(fs)

	deliveries, err := svc.ListDeliveriesForEvent(context.Background(), "cust_test", "evt_test")
	if err != nil {
		t.Fatalf("ListDeliveriesForEvent returned error: %v", err)
	}
	if len(deliveries) != 1 || deliveries[0].DeliveryID != "del_test" {
		t.Fatalf("unexpected deliveries: %+v", deliveries)
	}

	_, err = svc.ListDeliveriesForEvent(context.Background(), "other_customer", "evt_test")
	if !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("wrong-customer error = %v, want ErrNotFound", err)
	}
}

func TestGetDeliveryWithAttemptsChecksCustomerOwnership(t *testing.T) {
	fs := deliveryServiceFixture()
	fs.AttemptsByDelivery["del_test"] = []domain.DeliveryAttempt{{DeliveryID: "del_test", Attempt: 1, StatusCode: 200}}
	svc := NewDeliveryService(fs)

	d, attempts, err := svc.GetDeliveryWithAttempts(context.Background(), "cust_test", "del_test")
	if err != nil {
		t.Fatalf("GetDeliveryWithAttempts returned error: %v", err)
	}
	if d.DeliveryID != "del_test" || len(attempts) != 1 || attempts[0].StatusCode != 200 {
		t.Fatalf("unexpected delivery/attempts: %+v %+v", d, attempts)
	}

	_, _, err = svc.GetDeliveryWithAttempts(context.Background(), "other_customer", "del_test")
	if !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("wrong-customer error = %v, want ErrNotFound", err)
	}
}

func TestReplayDeliveryIncrementsReplayAndCreatesOutbox(t *testing.T) {
	fs := deliveryServiceFixture()
	svc := NewDeliveryService(fs)

	updated, err := svc.ReplayDelivery(context.Background(), "cust_test", "del_test")
	if err != nil {
		t.Fatalf("ReplayDelivery returned error: %v", err)
	}
	if updated.Status != domain.DeliveryQueued || updated.ReplayCount != 1 {
		t.Fatalf("delivery was not queued for replay: %+v", updated)
	}
	if len(fs.Outboxes) != 1 || fs.Outboxes[0].DeliveryID != "del_test" {
		t.Fatalf("replay outbox not created: %+v", fs.Outboxes)
	}
}

func deliveryServiceFixture() *testutil.FakeStore {
	fs := testutil.NewFakeStore()
	fs.PutEvent(domain.Event{EventID: "evt_test", CustomerID: "cust_test"})
	fs.PutDelivery(domain.Delivery{
		PK: "EVENT#evt_test", SK: "DELIVERY#del_test", GSI1PK: "DELIVERY#del_test", GSI1SK: "METADATA",
		EntityType: "DELIVERY", DeliveryID: "del_test", EventID: "evt_test", EndpointID: "ep_test", CustomerID: "cust_test",
		Status: domain.DeliveryFailed, AttemptCount: 1,
	})
	return fs
}
