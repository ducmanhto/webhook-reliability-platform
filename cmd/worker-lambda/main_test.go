package main

import (
	"context"
	"errors"
	"testing"

	awsevents "github.com/aws/aws-lambda-go/events"

	"github.com/ducmanhto/webhook-reliability-platform/internal/domain"
)

type fakeProcessor struct {
	seen           []domain.QueueMessage
	failDeliveryID string
}

func (p *fakeProcessor) Process(ctx context.Context, msg domain.QueueMessage) error {
	p.seen = append(p.seen, msg)
	if msg.DeliveryID == p.failDeliveryID {
		return errors.New("worker failed")
	}
	return nil
}

func TestWorkerLambdaReportsOnlyFailedMessages(t *testing.T) {
	proc := &fakeProcessor{failDeliveryID: "del_fail"}
	wl := &WorkerLambda{worker: proc}

	resp, err := wl.Handle(context.Background(), awsevents.SQSEvent{Records: []awsevents.SQSMessage{
		{MessageId: "bad-json", Body: `not-json`},
		{MessageId: "ok", Body: `{"deliveryId":"del_ok","eventId":"evt_1","endpointId":"ep_1","customerId":"cust_1","attempt":1}`},
		{MessageId: "process-fail", Body: `{"deliveryId":"del_fail","eventId":"evt_2","endpointId":"ep_2","customerId":"cust_1","attempt":1}`},
	}})
	if err != nil {
		t.Fatalf("Handle returned error: %v", err)
	}
	if len(proc.seen) != 2 {
		t.Fatalf("processed messages = %d, want 2", len(proc.seen))
	}
	if len(resp.BatchItemFailures) != 2 {
		t.Fatalf("failures = %+v, want 2 failures", resp.BatchItemFailures)
	}
	got := map[string]bool{}
	for _, failure := range resp.BatchItemFailures {
		got[failure.ItemIdentifier] = true
	}
	if !got["bad-json"] || !got["process-fail"] || got["ok"] {
		t.Fatalf("unexpected failure set: %+v", got)
	}
}
