package ids

import (
	"strings"
	"testing"
)

func TestNewUsesPrefixAndProducesUniqueIDs(t *testing.T) {
	first, err := New("evt")
	if err != nil {
		t.Fatalf("New returned error: %v", err)
	}
	second, err := New("evt")
	if err != nil {
		t.Fatalf("New returned error: %v", err)
	}
	if !strings.HasPrefix(first, "evt_") || !strings.HasPrefix(second, "evt_") {
		t.Fatalf("ids did not use prefix: %q %q", first, second)
	}
	if first == second {
		t.Fatalf("two generated IDs were equal: %q", first)
	}
}

func TestNewSecretUsesWebhookSecretPrefix(t *testing.T) {
	secret, err := NewSecret()
	if err != nil {
		t.Fatalf("NewSecret returned error: %v", err)
	}
	if !strings.HasPrefix(secret, "whsec_") {
		t.Fatalf("secret %q missing whsec_ prefix", secret)
	}
	if len(secret) < len("whsec_")+40 {
		t.Fatalf("secret looks too short: %q", secret)
	}
}
