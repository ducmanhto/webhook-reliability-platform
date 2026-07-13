package service

import (
    "context"
    "crypto/sha256"
    "encoding/hex"
    "encoding/json"
    "fmt"
    "time"
    "github.com/ducmanhto/webhook-reliability-platform/internal/domain"
    "github.com/ducmanhto/webhook-reliability-platform/internal/ids"
    "github.com/ducmanhto/webhook-reliability-platform/internal/store"
)

type CreateEventInput struct {
    Type    string          `json:"type"`
    Payload json.RawMessage `json:"payload"`
}

type CreateEventResult struct {
    EventID       string `json:"eventId"`
    Created       bool   `json:"created"`
    DeliveryCount int    `json:"deliveryCount"`
}

type EventService struct {
    store store.Store
    now   func() time.Time
}

func NewEventService(s store.Store) *EventService {
    return &EventService{store: s, now: time.Now}
}

func (s *EventService) CreateEvent(ctx context.Context, customerID, idempotencyKey string, input CreateEventInput) (CreateEventResult, error) {
    // Normalize event type
    eventType := strings.TrimSpace(strings.ToLower(input.Type))
    if eventType == "" {
        return CreateEventResult{}, errors.New("event type required")
    }
    // Validate payload is valid JSON
    if len(input.Payload) == 0 || !json.Valid(input.Payload) {
        return CreateEventResult{}, errors.New("payload must be valid JSON")
    }

    // Generate event ID
    eventID, _ := ids.New("evt")
    now := s.now()
    event := domain.Event{
        PK:          "CUSTOMER#" + customerID,
        SK:          "EVENT#" + eventID,
        GSI1PK:      "EVENT#" + eventID,
        GSI1SK:      "METADATA",
        EntityType:  "EVENT",
        EventID:     eventID,
        CustomerID:  customerID,
        Type:        eventType,
        PayloadJSON: string(input.Payload),
        CreatedAt:   domain.NowString(now),
        SchemaVersion: 1,
    }

    // Hash idempotency key
    hash := sha256.Sum256([]byte(idempotencyKey))
    idemHash := hex.EncodeToString(hash[:])
    expiresAt := now.Add(24 * time.Hour)

    actualID, created, err := s.store.CreateEventIdempotently(ctx, event, idemHash, expiresAt)
    if err != nil {
        return CreateEventResult{}, err
    }
    if !created {
        // Idempotent hit – return existing event ID
        return CreateEventResult{EventID: actualID, Created: false}, nil
    }

    // Find matching endpoints
    endpoints, err := s.store.ListEndpoints(ctx, customerID)
    if err != nil {
        return CreateEventResult{}, err
    }

    deliveryCount := 0
    for _, ep := range endpoints {
        if !ep.Enabled || !subscribesTo(ep, eventType) {
            continue
        }
        deliveryID, _ := ids.New("del")
        delivery := domain.Delivery{
            PK:          "EVENT#" + eventID,
            SK:          "DELIVERY#" + deliveryID,
            GSI1PK:      "DELIVERY#" + deliveryID,
            GSI1SK:      "METADATA",
            EntityType:  "DELIVERY",
            DeliveryID:  deliveryID,
            EventID:     eventID,
            EndpointID:  ep.EndpointID,
            CustomerID:  customerID,
            Status:      domain.DeliveryPending,
            AttemptCount: 0,
            ReplayCount:  0,
            CreatedAt:   domain.NowString(now),
            UpdatedAt:   domain.NowString(now),
        }

        // Build queue message
        msg := domain.QueueMessage{
            DeliveryID: deliveryID,
            EventID:    eventID,
            EndpointID: ep.EndpointID,
            CustomerID: customerID,
            Attempt:    1,
        }
        msgJSON, _ := json.Marshal(msg)

        // Outbox item
        outboxID, _ := ids.New("out")
        outbox := domain.OutboxItem{
            PK:           "OUTBOX#" + outboxID,
            SK:           "MESSAGE",
            EntityType:   "OUTBOX",
            OutboxID:     outboxID,
            DeliveryID:   deliveryID,
            MessageJSON:  string(msgJSON),
            DelaySeconds: 0,
            Status:       "PENDING",
            CreatedAt:    domain.NowString(now),
            UpdatedAt:    domain.NowString(now),
        }

        if err := s.store.CreateDeliveryWithOutbox(ctx, delivery, outbox); err != nil {
            // Log error but continue? For simplicity, return error.
            return CreateEventResult{}, err
        }
        deliveryCount++
    }

    return CreateEventResult{
        EventID:       eventID,
        Created:       true,
        DeliveryCount: deliveryCount,
    }, nil
}

func subscribesTo(ep domain.Endpoint, eventType string) bool {
    for _, t := range ep.EventTypes {
        if t == eventType || t == "*" {
            return true
        }
    }
    return false
}