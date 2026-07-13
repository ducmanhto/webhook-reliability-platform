package auth

import (
    "context"
    "crypto/sha256"
    "encoding/hex"
    "strings"
    "github.com/ducmanhto/webhook-reliability-platform/internal/store"
)

type contextKey string
const customerIDKey contextKey = "customerID"

type Authenticator struct {
    store store.Store
}

func NewAuthenticator(s store.Store) *Authenticator {
    return &Authenticator{store: s}
}

func HashAPIKey(key string) string {
    sum := sha256.Sum256([]byte(key))
    return hex.EncodeToString(sum[:])
}

func (a *Authenticator) Authenticate(ctx context.Context, header string) (context.Context, error) {
    key := strings.TrimSpace(header)
    if key == "" {
        return ctx, store.ErrUnauthorized
    }
    record, err := a.store.GetCustomerByAPIKeyHash(ctx, HashAPIKey(key))
    if err != nil || !record.Enabled {
        return ctx, store.ErrUnauthorized
    }
    return context.WithValue(ctx, customerIDKey, record.CustomerID), nil
}

func CustomerID(ctx context.Context) (string, bool) {
    id, ok := ctx.Value(customerIDKey).(string)
    return id, ok
}