package ids

import (
    "crypto/rand"
    "encoding/base64"
    "encoding/hex"
    "fmt"
)

// New generates a random ID with a given prefix (e.g., "cust_", "evt_")
func New(prefix string) (string, error) {
    b := make([]byte, 16)
    if _, err := rand.Read(b); err != nil {
        return "", fmt.Errorf("generate random id: %w", err)
    }
    return prefix + "_" + hex.EncodeToString(b), nil
}

// NewSecret generates a webhook secret with "whsec_" prefix
func NewSecret() (string, error) {
    b := make([]byte, 32)
    if _, err := rand.Read(b); err != nil {
        return "", fmt.Errorf("generate secret: %w", err)
    }
    return "whsec_" + base64.RawURLEncoding.EncodeToString(b), nil
}