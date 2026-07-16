package service

import (
	"context"
	"strings"
	"testing"

	"github.com/ducmanhto/webhook-reliability-platform/internal/domain"
	"github.com/ducmanhto/webhook-reliability-platform/internal/testutil"
)

func TestCreateEndpointAllowsPrivateURLsWhenConfiguredAndNormalizesEventTypes(t *testing.T) {
	fs := testutil.NewFakeStore()
	svc := NewWebhookService(fs, true)

	ep, err := svc.CreateEndpoint(context.Background(), "cust_test", CreateEndpointInput{
		URL:        "http://127.0.0.1:9999/success",
		EventTypes: []string{" Order.Created ", "order.created", "", "Invoice.Paid"},
	})
	if err != nil {
		t.Fatalf("CreateEndpoint returned error: %v", err)
	}
	if ep.CustomerID != "cust_test" || ep.EndpointID == "" || !strings.HasPrefix(ep.Secret, "whsec_") || !ep.Enabled {
		t.Fatalf("endpoint fields not populated: %+v", ep)
	}
	if got, want := strings.Join(ep.EventTypes, ","), "order.created,invoice.paid"; got != want {
		t.Fatalf("event types = %q, want %q", got, want)
	}
	stored, _ := fs.GetEndpoint(context.Background(), ep.EndpointID)
	if stored.EndpointID != ep.EndpointID {
		t.Fatalf("endpoint was not stored")
	}
}

func TestCreateEndpointRejectsInvalidInputs(t *testing.T) {
	fs := testutil.NewFakeStore()
	svc := NewWebhookService(fs, true)
	cases := []CreateEndpointInput{
		{URL: "not a url", EventTypes: []string{"order.created"}},
		{URL: "ftp://example.com/hook", EventTypes: []string{"order.created"}},
		{URL: "http://127.0.0.1:9999/hook", EventTypes: []string{"", "  "}},
	}
	for _, input := range cases {
		if _, err := svc.CreateEndpoint(context.Background(), "cust_test", input); err == nil {
			t.Fatalf("CreateEndpoint(%+v) returned nil error, want validation error", input)
		}
	}
}

func TestCreateEndpointRejectsPrivateOrHTTPURLsWhenPrivateEndpointsDisabled(t *testing.T) {
	fs := testutil.NewFakeStore()
	svc := NewWebhookService(fs, false)

	if _, err := svc.CreateEndpoint(context.Background(), "cust_test", CreateEndpointInput{
		URL: "http://example.com/hook", EventTypes: []string{"order.created"},
	}); err == nil || !strings.Contains(err.Error(), "HTTPS required") {
		t.Fatalf("HTTP URL error = %v, want HTTPS required", err)
	}

	if _, err := svc.CreateEndpoint(context.Background(), "cust_test", CreateEndpointInput{
		URL: "https://127.0.0.1/hook", EventTypes: []string{"order.created"},
	}); err == nil || !strings.Contains(err.Error(), "private network") {
		t.Fatalf("private URL error = %v, want private network rejection", err)
	}
}

func TestCreateEndpointEnforcesTwentyEndpointLimit(t *testing.T) {
	fs := testutil.NewFakeStore()
	for i := 0; i < 20; i++ {
		fs.PutEndpoint(domain.Endpoint{EndpointID: string(rune('a' + i)), CustomerID: "cust_test", Enabled: true})
	}
	svc := NewWebhookService(fs, true)
	_, err := svc.CreateEndpoint(context.Background(), "cust_test", CreateEndpointInput{
		URL: "http://127.0.0.1:9999/success", EventTypes: []string{"order.created"},
	})
	if err == nil || !strings.Contains(err.Error(), "maximum 20") {
		t.Fatalf("error = %v, want maximum 20", err)
	}
}
