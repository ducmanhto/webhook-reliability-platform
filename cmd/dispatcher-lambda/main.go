package main

import (
	"context"
	"github.com/aws/aws-lambda-go/events"
	"github.com/aws/aws-lambda-go/lambda"
	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	appconfig "github.com/ducmanhto/webhook-reliability-platform/internal/config"
	"github.com/ducmanhto/webhook-reliability-platform/internal/publisher"
	"github.com/ducmanhto/webhook-reliability-platform/internal/store"
	"log"
	"strconv"
)

type queuePublisher interface {
	Publish(ctx context.Context, body string, delaySeconds int32) error
}
type Dispatcher struct {
	publisher queuePublisher
	store     store.Store
}

func (d *Dispatcher) Handle(ctx context.Context, event events.DynamoDBEvent) error {
	for _, record := range event.Records {
		if record.EventName != "INSERT" && record.EventName != "MODIFY" {
			continue
		}
		image := record.Change.NewImage
		if image == nil {
			continue
		}
		entityType, ok := image["entityType"]
		if !ok || entityType.String() != "OUTBOX" {
			continue
		}
		status, ok := image["status"]
		if !ok || status.String() != "PENDING" {
			continue
		}
		msgJSON, ok := image["messageJSON"]
		if !ok {
			// Backward compatible fallback for any old test/manual records.
			msgJSON, ok = image["messageJson"]
		}
		if !ok {
			continue
		}
		delayAttr, ok := image["delaySeconds"]
		if !ok {
			continue
		}
		delay, _ := strconv.ParseInt(delayAttr.Number(), 10, 32)
		pk := image["PK"].String()
		sk := image["SK"].String()

		if err := d.publisher.Publish(ctx, msgJSON.String(), int32(delay)); err != nil {
			log.Printf("Failed to publish SQS: %v", err)
			return err
		}
		if err := d.store.MarkOutboxSent(ctx, pk, sk); err != nil {
			log.Printf("Failed to mark outbox sent: %v", err)
			// Continue – we already published; idempotent worker handles duplicates
		}
	}
	return nil
}

func main() {
	cfg, err := appconfig.Load()
	if err != nil {
		log.Fatal(err)
	}

	awsCfg, err := awsconfig.LoadDefaultConfig(context.Background())
	if err != nil {
		log.Fatal(err)
	}
	dynamoClient := dynamodb.NewFromConfig(awsCfg)
	dynamoStore := store.NewDynamoStoreWithClient(dynamoClient, cfg.TableName)
	sqsClient := sqs.NewFromConfig(awsCfg)
	sqsPublisher := publisher.NewSQSPublisher(sqsClient, cfg.QueueURL)
	dispatcher := &Dispatcher{publisher: sqsPublisher, store: dynamoStore}
	lambda.Start(dispatcher.Handle)
}
