package service

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"testing"
	"time"

	"github.com/ducmanhto/webhook-reliability-platform/internal/domain"
	"github.com/ducmanhto/webhook-reliability-platform/internal/testutil"
)

func TestCreateEventCreatesDeliveriesAndOutboxesForMatchingEnabledEndpoints(t *testing.T) {
	fs := testutil.NewFakeStore()
	fs.PutEndpoint(endpoint("ep_match", "cust_test", true, []string{"order.created"}))
	fs.PutEndpoint(endpoint("ep_wildcard", "cust_test", true, []string{"*"}))
	fs.PutEndpoint(endpoint("ep_disabled", "cust_test", false, []string{"order.created"}))
	fs.PutEndpoint(endpoint("ep_wrong_type", "cust_test", true, []string{"invoice.paid"}))

	svc := NewEventService(fs)
	fixed := time.Date(2026, 7, 12, 18, 0, 0, 0, time.UTC)
	svc.now = func() time.Time { return fixed }

	result, err := svc.CreateEvent(context.Background(), "cust_test", "idem-1", CreateEventInput{
		Type:    " Order.Created ",
		Payload: json.RawMessage(`{"orderId":"ord_123"}`),
	})
	if err != nil {
		t.Fatalf("CreateEvent returned error: %v", err)
	}
	if !result.Created || result.EventID == "" || result.DeliveryCount != 2 {
		t.Fatalf("unexpected result: %+v", result)
	}

	ev, _ := fs.GetEvent(context.Background(), result.EventID)
	if ev.Type != "order.created" || ev.PayloadJSON != `{"orderId":"ord_123"}` || ev.SchemaVersion != 1 {
		t.Fatalf("event not normalized/stored correctly: %+v", ev)
	}
	deliveries, _ := fs.ListDeliveriesForEvent(context.Background(), result.EventID)
	if len(deliveries) != 2 {
		t.Fatalf("deliveries len = %d, want 2: %+v", len(deliveries), deliveries)
	}
	if len(fs.Outboxes) != 2 {
		t.Fatalf("outboxes len = %d, want 2", len(fs.Outboxes))
	}
	for _, outbox := range fs.Outboxes {
		var msg domain.QueueMessage
		if err := json.Unmarshal([]byte(outbox.MessageJSON), &msg); err != nil {
			t.Fatalf("outbox message is invalid JSON: %v", err)
		}
		if msg.EventID != result.EventID || msg.CustomerID != "cust_test" || msg.Attempt != 1 {
			t.Fatalf("unexpected outbox queue message: %+v", msg)
		}
	}
}

func TestCreateEventIdempotencyReturnsOriginalEvent(t *testing.T) {
	fs := testutil.NewFakeStore()
	fs.PutEndpoint(endpoint("ep_match", "cust_test", true, []string{"order.created"}))
	svc := NewEventService(fs)

	first, err := svc.CreateEvent(context.Background(), "cust_test", "same-key", CreateEventInput{
		Type: "order.created", Payload: json.RawMessage(`{"n":1}`),
	})
	if err != nil {
		t.Fatalf("first CreateEvent returned error: %v", err)
	}
	second, err := svc.CreateEvent(context.Background(), "cust_test", "same-key", CreateEventInput{
		Type: "order.created", Payload: json.RawMessage(`{"n":2}`),
	})
	if err != nil {
		t.Fatalf("second CreateEvent returned error: %v", err)
	}
	if second.Created || second.EventID != first.EventID || second.DeliveryCount != 0 {
		t.Fatalf("idempotent result = %+v, first = %+v", second, first)
	}
	if len(fs.Outboxes) != 1 {
		t.Fatalf("idempotent retry created additional outbox items: %+v", fs.Outboxes)
	}

	hash := sha256.Sum256([]byte("same-key"))
	idemHash := hex.EncodeToString(hash[:])
	if fs.Idempotency["cust_test:"+idemHash] != first.EventID {
		t.Fatalf("idempotency hash was not stored as expected")
	}
}

func TestCreateEventRejectsInvalidEventTypeOrPayload(t *testing.T) {
	fs := testutil.NewFakeStore()
	svc := NewEventService(fs)
	cases := []CreateEventInput{
		{Type: "", Payload: json.RawMessage(`{"ok":true}`)},
		{Type: "order.created", Payload: nil},
		{Type: "order.created", Payload: json.RawMessage(`not json`)},
	}
	for _, input := range cases {
		if _, err := svc.CreateEvent(context.Background(), "cust_test", "key", input); err == nil {
			t.Fatalf("CreateEvent(%+v) returned nil error, want validation error", input)
		}
	}
}

func endpoint(id, customerID string, enabled bool, eventTypes []string) domain.Endpoint {
	return domain.Endpoint{
		PK: "CUSTOMER#" + customerID, SK: "ENDPOINT#" + id, GSI1PK: "ENDPOINT#" + id, GSI1SK: "METADATA",
		EntityType: "ENDPOINT", EndpointID: id, CustomerID: customerID, URL: "http://127.0.0.1:9999/success",
		Secret: "whsec_test", EventTypes: eventTypes, Enabled: enabled,
	}
}
