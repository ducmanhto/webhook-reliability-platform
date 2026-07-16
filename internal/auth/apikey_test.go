package auth

import (
	"context"
	"github.com/ducmanhto/webhook-reliability-platform/internal/domain"
	"github.com/ducmanhto/webhook-reliability-platform/internal/testutil"
	"testing"
)

func TestHashAPIKeyIsDeterministicSHA256Hex(t *testing.T) {
	got := HashAPIKey("test_api_key")
	want := "5dec7e1c36e8ec7f526cfa8ff6dc788daad76f6dd34467662eb47990dca6b55d"
	if got != want {
		t.Fatalf("HashAPIKey() = %s, want %s", got, want)
	}
}

func TestAuthenticateTrimsKeyAndStoresCustomerIDInContext(t *testing.T) {
	fs := testutil.NewFakeStore()
	fs.PutAPIKey(HashAPIKey("test_api_key"), domain.APIKeyRecord{
		CustomerID: "cust_test",
		Enabled:    true,
	})
	ctx, err := NewAuthenticator(fs).Authenticate(context.Background(), "test_api_key ")
	if err != nil {
		t.Fatalf("Authenticate returned error: %v", err)
	}
	got, ok := CustomerID(ctx)
	if !ok || got != "cust_test" {
		t.Fatalf("CustomerID(ctx) = %q, %v; want cust_test, true", got, ok)
	}
}

func TestAuthenticateRejectsMissingUnknownOrDisabledKeys(t *testing.T) {
	fs := testutil.NewFakeStore()
	fs.PutAPIKey(HashAPIKey("disabled"), domain.APIKeyRecord{CustomerID: "cust_test", Enabled: false})
	authn := NewAuthenticator(fs)
	cases := []string{"", "unknown", "disabled"}
	for _, key := range cases {
		if _, err := authn.Authenticate(context.Background(), key); err == nil {
			t.Fatalf("Authenticate(%q) returned nil error, want unauthorized", key)
		}
	}
}
