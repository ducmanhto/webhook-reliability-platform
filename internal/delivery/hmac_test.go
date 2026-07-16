package delivery

import "testing"

func TestSignAndVerify(t *testing.T) {
	body := []byte(`{"id":"evt_1","type":"order.created","data":{"id":123}}`)
	sig := Sign("whsec_test", 1700000000, body)
	if sig == "" || len(sig) <= len("v1=") || sig[:3] != "v1=" {
		t.Fatalf("signature has unexpected format: %q", sig)
	}
	if !Verify("whsec_test", 1700000000, body, sig) {
		t.Fatalf("Verify returned false for a valid signature")
	}
	if Verify("wrong", 1700000000, body, sig) {
		t.Fatalf("Verify returned true for wrong secret")
	}
	if Verify("whsec_test", 1700000001, body, sig) {
		t.Fatalf("Verify returned true for wrong timestamp")
	}
	if Verify("whsec_test", 1700000000, []byte(`{"id":"tampered"}`), sig) {
		t.Fatalf("Verify returned true for tampered body")
	}
}
