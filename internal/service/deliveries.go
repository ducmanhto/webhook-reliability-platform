package service

import (
    "context"
    "encoding/json"
    "errors"
    "time"
    "github.com/ducmanhto/webhook-reliability-platform/internal/domain"
    "github.com/ducmanhto/webhook-reliability-platform/internal/ids"
    "github.com/ducmanhto/webhook-reliability-platform/internal/store"
)

type DeliveryService struct {
    store store.Store
    now   func() time.Time
}

func NewDeliveryService(s store.Store) *DeliveryService {
    return &DeliveryService{store: s, now: time.Now}
}

func (s *DeliveryService) ListDeliveriesForEvent(ctx context.Context, customerID, eventID string) ([]domain.Delivery, error) {
    ev, err := s.store.GetEvent(ctx, eventID)
    if err != nil {
        return nil, err
    }
    if ev.CustomerID != customerID {
        return nil, store.ErrNotFound
    }
    return s.store.ListDeliveriesForEvent(ctx, eventID)
}

func (s *DeliveryService) GetDeliveryWithAttempts(ctx context.Context, customerID, deliveryID string) (domain.Delivery, []domain.DeliveryAttempt, error) {
    d, err := s.store.GetDelivery(ctx, deliveryID)
    if err != nil {
        return domain.Delivery{}, nil, err
    }
    if d.CustomerID != customerID {
        return domain.Delivery{}, nil, store.ErrNotFound
    }
    attempts, err := s.store.ListAttempts(ctx, deliveryID)
    if err != nil {
        return domain.Delivery{}, nil, err
    }
    return d, attempts, nil
}

func (s *DeliveryService) ReplayDelivery(ctx context.Context, customerID, deliveryID string) (domain.Delivery, error) {
    d, err := s.store.GetDelivery(ctx, deliveryID)
    if err != nil {
        return domain.Delivery{}, err
    }
    if d.CustomerID != customerID {
        return domain.Delivery{}, store.ErrNotFound
    }
    nextAttempt := d.AttemptCount + 1
    msg := domain.QueueMessage{
        DeliveryID: d.DeliveryID,
        EventID:    d.EventID,
        EndpointID: d.EndpointID,
        CustomerID: d.CustomerID,
        Attempt:    nextAttempt,
    }
    msgJSON, _ := json.Marshal(msg)
    outboxID, _ := ids.New("out")
    now := s.now()
    outbox := domain.OutboxItem{
        PK:           "OUTBOX#" + outboxID,
        SK:           "MESSAGE",
        EntityType:   "OUTBOX",
        OutboxID:     outboxID,
        DeliveryID:   d.DeliveryID,
        MessageJSON:  string(msgJSON),
        DelaySeconds: 0,
        Status:       "PENDING",
        CreatedAt:    domain.NowString(now),
        UpdatedAt:    domain.NowString(now),
    }
    if err := s.store.IncrementReplay(ctx, deliveryID, outbox); err != nil {
        return domain.Delivery{}, err
    }
    updated, err := s.store.GetDelivery(ctx, deliveryID)
    if err != nil {
        return domain.Delivery{}, err
    }
    return updated, nil
}