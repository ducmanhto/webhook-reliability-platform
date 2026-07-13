package store

import (
    "context"
    "time"
    "github.com/ducmanhto/webhook-reliability-platform/internal/domain"
)

type Store interface {
    // Customer & API key
    GetCustomerByAPIKeyHash(ctx context.Context, hash string) (domain.APIKeyRecord, error)
    CreateCustomer(ctx context.Context, cust domain.Customer, key domain.APIKeyRecord) error

    // Endpoints
    CreateEndpoint(ctx context.Context, ep domain.Endpoint) error
    ListEndpoints(ctx context.Context, customerID string) ([]domain.Endpoint, error)
    GetEndpoint(ctx context.Context, endpointID string) (domain.Endpoint, error)
    DeleteEndpoint(ctx context.Context, endpointID string) error // soft delete

    // Events & Idempotency
    CreateEventIdempotently(ctx context.Context, event domain.Event, idempotencyHash string, expiresAt time.Time) (eventID string, created bool, err error)
    GetEvent(ctx context.Context, eventID string) (domain.Event, error)

    // Deliveries & Outbox
    CreateDeliveryWithOutbox(ctx context.Context, delivery domain.Delivery, outbox domain.OutboxItem) error
    GetDelivery(ctx context.Context, deliveryID string) (domain.Delivery, error)
    ListDeliveriesForEvent(ctx context.Context, eventID string) ([]domain.Delivery, error)
    AcquireDeliveryAttempt(ctx context.Context, deliveryID string, attempt int, leaseDuration time.Duration) (bool, error)
    SaveSuccessfulAttempt(ctx context.Context, delivery domain.Delivery, attempt domain.DeliveryAttempt) error
    SaveFailedAttemptWithRetry(ctx context.Context, delivery domain.Delivery, attempt domain.DeliveryAttempt, nextOutbox *domain.OutboxItem) error
	ListAttempts(ctx context.Context, deliveryID string) ([]domain.DeliveryAttempt, error)
	
    // Replay
    IncrementReplay(ctx context.Context, deliveryID string, outbox domain.OutboxItem) error

    // Rate limiting
    IncrementRateLimit(ctx context.Context, customerID, window string, limit int) (bool, error)

    // Outbox (for dispatcher)
    MarkOutboxSent(ctx context.Context, pk, sk string) error
}

// Common errors
var (
    ErrNotFound          = errors.New("not found")
    ErrConditionFailed   = errors.New("condition failed")
    ErrDuplicate         = errors.New("duplicate")
    ErrRateLimitExceeded = errors.New("rate limit exceeded")
)