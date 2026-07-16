package main

import (
	"context"
	"errors"
	"testing"

	awsevents "github.com/aws/aws-lambda-go/events"

	"github.com/ducmanhto/webhook-reliability-platform/internal/testutil"
)

type fakePublisher struct {
	bodies []string
	delays []int32
	err    error
}

func (p *fakePublisher) Publish(ctx context.Context, body string, delaySeconds int32) error {
	p.bodies = append(p.bodies, body)
	p.delays = append(p.delays, delaySeconds)
	return p.err
}

func TestDispatcherPublishesPendingOutboxAndMarksSent(t *testing.T) {
	fs := testutil.NewFakeStore()
	pub := &fakePublisher{}
	dispatcher := &Dispatcher{publisher: pub, store: fs}

	event := awsevents.DynamoDBEvent{Records: []awsevents.DynamoDBEventRecord{
		{
			EventName: "INSERT",
			Change: awsevents.DynamoDBStreamRecord{NewImage: map[string]awsevents.DynamoDBAttributeValue{
				"PK":           eventsString("OUTBOX#out_test"),
				"SK":           eventsString("MESSAGE"),
				"entityType":   eventsString("OUTBOX"),
				"status":       eventsString("PENDING"),
				"messageJSON":  eventsString(`{"deliveryId":"del_test","attempt":1}`),
				"delaySeconds": eventsNumber("12"),
			}},
		},
	}}

	if err := dispatcher.Handle(context.Background(), event); err != nil {
		t.Fatalf("Handle returned error: %v", err)
	}
	if len(pub.bodies) != 1 || pub.bodies[0] == "" || pub.delays[0] != 12 {
		t.Fatalf("publisher calls = bodies:%+v delays:%+v", pub.bodies, pub.delays)
	}
	if len(fs.MarkedOutbox) != 1 || fs.MarkedOutbox[0] != "OUTBOX#out_test|MESSAGE" {
		t.Fatalf("outbox not marked sent: %+v", fs.MarkedOutbox)
	}
}

func TestDispatcherIgnoresNonPendingOrNonOutboxRecords(t *testing.T) {
	fs := testutil.NewFakeStore()
	pub := &fakePublisher{}
	dispatcher := &Dispatcher{publisher: pub, store: fs}

	event := awsevents.DynamoDBEvent{Records: []awsevents.DynamoDBEventRecord{
		{EventName: "REMOVE", Change: awsevents.DynamoDBStreamRecord{NewImage: map[string]awsevents.DynamoDBAttributeValue{"entityType": eventsString("OUTBOX"), "status": eventsString("PENDING")}}},
		{EventName: "INSERT", Change: awsevents.DynamoDBStreamRecord{NewImage: map[string]awsevents.DynamoDBAttributeValue{"entityType": eventsString("EVENT"), "status": eventsString("PENDING")}}},
		{EventName: "INSERT", Change: awsevents.DynamoDBStreamRecord{NewImage: map[string]awsevents.DynamoDBAttributeValue{"entityType": eventsString("OUTBOX"), "status": eventsString("SENT")}}},
	}}
	if err := dispatcher.Handle(context.Background(), event); err != nil {
		t.Fatalf("Handle returned error: %v", err)
	}
	if len(pub.bodies) != 0 || len(fs.MarkedOutbox) != 0 {
		t.Fatalf("ignored records caused side effects: publisher=%+v marked=%+v", pub.bodies, fs.MarkedOutbox)
	}
}

func TestDispatcherReturnsPublishErrorAndDoesNotMarkSent(t *testing.T) {
	fs := testutil.NewFakeStore()
	pub := &fakePublisher{err: errors.New("sqs down")}
	dispatcher := &Dispatcher{publisher: pub, store: fs}

	event := awsevents.DynamoDBEvent{Records: []awsevents.DynamoDBEventRecord{{
		EventName: "INSERT",
		Change: awsevents.DynamoDBStreamRecord{NewImage: map[string]awsevents.DynamoDBAttributeValue{
			"PK": eventsString("OUTBOX#out_test"), "SK": eventsString("MESSAGE"), "entityType": eventsString("OUTBOX"), "status": eventsString("PENDING"), "messageJSON": eventsString(`{"deliveryId":"del_test"}`), "delaySeconds": eventsNumber("0"),
		}},
	}}}
	if err := dispatcher.Handle(context.Background(), event); err == nil {
		t.Fatalf("Handle returned nil error, want publish error")
	}
	if len(fs.MarkedOutbox) != 0 {
		t.Fatalf("outbox marked sent despite publish error: %+v", fs.MarkedOutbox)
	}
}

func eventsString(v string) awsevents.DynamoDBAttributeValue { return awsevents.NewStringAttribute(v) }
func eventsNumber(v string) awsevents.DynamoDBAttributeValue { return awsevents.NewNumberAttribute(v) }
