package publisher

import (
	"context"
	"testing"
	"time"

	"github.com/ducmanhto/webhook-reliability-platform/internal/domain"
)

type recordingHandler struct {
	ch chan domain.QueueMessage
}

func (h *recordingHandler) Process(ctx context.Context, msg domain.QueueMessage) error {
	h.ch <- msg
	return nil
}

func TestInlinePublisherPublishesAsynchronouslyAfterDelay(t *testing.T) {
	handler := &recordingHandler{ch: make(chan domain.QueueMessage, 1)}
	pub := NewInlinePublisher(handler)
	msg := domain.QueueMessage{DeliveryID: "del_test", Attempt: 1}

	pub.Publish(msg, 25*time.Millisecond)

	select {
	case <-handler.ch:
		t.Fatalf("message processed before delay elapsed")
	case <-time.After(5 * time.Millisecond):
	}

	select {
	case got := <-handler.ch:
		if got.DeliveryID != msg.DeliveryID || got.Attempt != msg.Attempt {
			t.Fatalf("got message %+v, want %+v", got, msg)
		}
	case <-time.After(250 * time.Millisecond):
		t.Fatalf("message was not processed")
	}
}
