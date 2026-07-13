package publisher

import (
    "context"
    "time"
    "github.com/ducmanhto/webhook-reliability-platform/internal/domain"
)

type MessageHandler interface {
    Process(ctx context.Context, msg domain.QueueMessage) error
}

type InlinePublisher struct {
    handler MessageHandler
}

func NewInlinePublisher(h MessageHandler) *InlinePublisher {
    return &InlinePublisher{handler: h}
}

func (p *InlinePublisher) Publish(msg domain.QueueMessage, delay time.Duration) {
    go func() {
        timer := time.NewTimer(delay)
        defer timer.Stop()
        <-timer.C
        // Process with background context; errors are logged inside worker
        _ = p.handler.Process(context.Background(), msg)
    }()
}