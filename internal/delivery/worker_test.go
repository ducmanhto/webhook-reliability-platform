package delivery

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/ducmanhto/webhook-reliability-platform/internal/domain"
	"github.com/ducmanhto/webhook-reliability-platform/internal/testutil"
)

func TestWorkerProcessSuccessRecordsAttemptAndSignsRequest(t *testing.T) {
	fixed := time.Date(2026, 7, 12, 18, 0, 0, 0, time.UTC)
	secret := "whsec_worker_test"
	var gotBody []byte
	var gotHeader http.Header

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer r.Body.Close()
		gotHeader = r.Header.Clone()
		var err error
		gotBody, err = io.ReadAll(r.Body)
		if err != nil {
			t.Fatalf("read request body: %v", err)
		}
		ts, err := strconv.ParseInt(r.Header.Get("X-Webhook-Timestamp"), 10, 64)
		if err != nil {
			t.Fatalf("bad timestamp header: %v", err)
		}
		if !Verify(secret, ts, gotBody, r.Header.Get("X-Webhook-Signature")) {
			t.Fatalf("worker sent invalid HMAC signature")
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"ok":true}`))
	}))
	defer srv.Close()

	fs, msg := workerFixture(srv.URL, secret, true)
	w := NewWorker(fs, 2*time.Second, 3)
	w.now = func() time.Time { return fixed }

	if err := w.Process(context.Background(), msg); err != nil {
		t.Fatalf("Process returned error: %v", err)
	}

	d, _ := fs.GetDelivery(context.Background(), msg.DeliveryID)
	if d.Status != domain.DeliverySucceeded || d.AttemptCount != 1 || d.LastStatusCode != http.StatusOK {
		t.Fatalf("delivery not marked succeeded: %+v", d)
	}
	attempts, _ := fs.ListAttempts(context.Background(), msg.DeliveryID)
	if len(attempts) != 1 || attempts[0].StatusCode != http.StatusOK || !strings.Contains(attempts[0].ResponsePreview, "ok") {
		t.Fatalf("attempt not recorded correctly: %+v", attempts)
	}
	if gotHeader.Get("X-Webhook-ID") != msg.DeliveryID || gotHeader.Get("X-Webhook-Event-ID") != msg.EventID {
		t.Fatalf("missing webhook identity headers: %#v", gotHeader)
	}
	var envelope domain.WebhookEnvelope
	if err := json.Unmarshal(gotBody, &envelope); err != nil {
		t.Fatalf("request body was not a webhook envelope: %v", err)
	}
	if envelope.ID != msg.EventID || envelope.Type != "order.created" || string(envelope.Data) != `{"orderId":"ord_123"}` {
		t.Fatalf("unexpected envelope: %+v data=%s", envelope, string(envelope.Data))
	}
}

func TestWorkerRetryableFailureCreatesRetryOutbox(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
		_, _ = w.Write([]byte("temporary error"))
	}))
	defer srv.Close()

	fs, msg := workerFixture(srv.URL, "whsec_worker_test", true)
	w := NewWorker(fs, 2*time.Second, 3)
	if err := w.Process(context.Background(), msg); err != nil {
		t.Fatalf("Process returned error: %v", err)
	}

	d, _ := fs.GetDelivery(context.Background(), msg.DeliveryID)
	if d.Status != domain.DeliveryRetrying || d.AttemptCount != 1 || d.LastStatusCode != http.StatusInternalServerError {
		t.Fatalf("delivery not marked retrying: %+v", d)
	}
	if len(fs.Outboxes) != 1 {
		t.Fatalf("expected one retry outbox, got %d", len(fs.Outboxes))
	}
	var next domain.QueueMessage
	if err := json.Unmarshal([]byte(fs.Outboxes[0].MessageJSON), &next); err != nil {
		t.Fatalf("retry outbox message is not JSON: %v", err)
	}
	if next.Attempt != 2 || next.DeliveryID != msg.DeliveryID {
		t.Fatalf("unexpected retry message: %+v", next)
	}
	if fs.Outboxes[0].DelaySeconds < 30 || fs.Outboxes[0].DelaySeconds > 39 {
		t.Fatalf("retry delay = %d, want 30..39 seconds", fs.Outboxes[0].DelaySeconds)
	}
}

func TestWorkerPermanentFailureDoesNotRetry(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusBadRequest)
		_, _ = w.Write([]byte("bad request"))
	}))
	defer srv.Close()

	fs, msg := workerFixture(srv.URL, "whsec_worker_test", true)
	w := NewWorker(fs, 2*time.Second, 3)
	if err := w.Process(context.Background(), msg); err != nil {
		t.Fatalf("Process returned error: %v", err)
	}

	d, _ := fs.GetDelivery(context.Background(), msg.DeliveryID)
	if d.Status != domain.DeliveryFailed || d.LastStatusCode != http.StatusBadRequest {
		t.Fatalf("delivery not marked failed: %+v", d)
	}
	if len(fs.Outboxes) != 0 {
		t.Fatalf("expected no retry outbox, got %+v", fs.Outboxes)
	}
}

func TestWorkerExhaustsAtMaxAttempts(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	defer srv.Close()

	fs, msg := workerFixture(srv.URL, "whsec_worker_test", true)
	msg.Attempt = 2
	d, _ := fs.GetDelivery(context.Background(), msg.DeliveryID)
	d.AttemptCount = 1
	fs.PutDelivery(d)

	w := NewWorker(fs, 2*time.Second, 2)
	if err := w.Process(context.Background(), msg); err != nil {
		t.Fatalf("Process returned error: %v", err)
	}
	got, _ := fs.GetDelivery(context.Background(), msg.DeliveryID)
	if got.Status != domain.DeliveryExhausted || got.AttemptCount != 2 {
		t.Fatalf("delivery not exhausted: %+v", got)
	}
	if len(fs.Outboxes) != 0 {
		t.Fatalf("expected no retry outbox after exhaustion, got %+v", fs.Outboxes)
	}
}

func TestWorkerIgnoresDuplicateOrStaleAttempt(t *testing.T) {
	called := false
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		called = true
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	fs, msg := workerFixture(srv.URL, "whsec_worker_test", true)
	d, _ := fs.GetDelivery(context.Background(), msg.DeliveryID)
	d.AttemptCount = 1
	fs.PutDelivery(d)

	w := NewWorker(fs, 2*time.Second, 3)
	if err := w.Process(context.Background(), msg); err != nil {
		t.Fatalf("Process returned error: %v", err)
	}
	if called {
		t.Fatalf("duplicate attempt still called endpoint")
	}
}

func TestWorkerDisabledEndpointRecordsPermanentFailure(t *testing.T) {
	fs, msg := workerFixture("http://127.0.0.1:1/not-called", "whsec_worker_test", false)
	w := NewWorker(fs, 2*time.Second, 3)
	if err := w.Process(context.Background(), msg); err != nil {
		t.Fatalf("Process returned error: %v", err)
	}
	d, _ := fs.GetDelivery(context.Background(), msg.DeliveryID)
	if d.Status != domain.DeliveryFailed || d.LastError != "endpoint disabled" {
		t.Fatalf("disabled endpoint not marked failed: %+v", d)
	}
}

func workerFixture(url, secret string, enabled bool) (*testutil.FakeStore, domain.QueueMessage) {
	fs := testutil.NewFakeStore()
	event := domain.Event{
		PK: "CUSTOMER#cust_test", SK: "EVENT#evt_test", GSI1PK: "EVENT#evt_test", GSI1SK: "METADATA",
		EntityType: "EVENT", EventID: "evt_test", CustomerID: "cust_test", Type: "order.created",
		PayloadJSON: `{"orderId":"ord_123"}`, CreatedAt: "2026-07-12T18:00:00Z", SchemaVersion: 1,
	}
	endpoint := domain.Endpoint{
		PK: "CUSTOMER#cust_test", SK: "ENDPOINT#ep_test", GSI1PK: "ENDPOINT#ep_test", GSI1SK: "METADATA",
		EntityType: "ENDPOINT", EndpointID: "ep_test", CustomerID: "cust_test", URL: url, Secret: secret,
		EventTypes: []string{"order.created"}, Enabled: enabled,
	}
	delivery := domain.Delivery{
		PK: "EVENT#evt_test", SK: "DELIVERY#del_test", GSI1PK: "DELIVERY#del_test", GSI1SK: "METADATA",
		EntityType: "DELIVERY", DeliveryID: "del_test", EventID: "evt_test", EndpointID: "ep_test", CustomerID: "cust_test",
		Status: domain.DeliveryPending,
	}
	fs.PutEvent(event)
	fs.PutEndpoint(endpoint)
	fs.PutDelivery(delivery)
	return fs, domain.QueueMessage{DeliveryID: "del_test", EventID: "evt_test", EndpointID: "ep_test", CustomerID: "cust_test", Attempt: 1}
}
