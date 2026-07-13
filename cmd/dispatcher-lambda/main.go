package main

import (
    "context"
    "log"
    "strconv"
    "github.com/aws/aws-lambda-go/events"
    "github.com/aws/aws-lambda-go/lambda"
    "github.com/aws/aws-sdk-go-v2/config"
    "github.com/aws/aws-sdk-go-v2/service/dynamodb"
    "github.com/aws/aws-sdk-go-v2/service/sqs"
    "github.com/ducmanhto/webhook-reliability-platform/internal/config"
    "github.com/ducmanhto/webhook-reliability-platform/internal/publisher"
    "github.com/ducmanhto/webhook-reliability-platform/internal/store"
)

type Dispatcher struct {
    publisher *publisher.SQSPublisher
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
        msgJSON, ok := image["messageJson"]
        if !ok {
            continue
        }
        delayStr := image["delaySeconds"].Number()
        delay, _ := strconv.ParseInt(delayStr, 10, 32)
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
    cfg, err := config.Load()
    if err != nil {
        log.Fatal(err)
    }
    awsCfg, _ := config.LoadDefaultConfig(context.Background())
    dynamoClient := dynamodb.NewFromConfig(awsCfg)
    dynamoStore := store.NewDynamoStoreWithClient(dynamoClient, cfg.TableName)
    sqsClient := sqs.NewFromConfig(awsCfg)
    sqsPub := publisher.NewSQSPublisher(sqsClient, cfg.QueueURL)

    dispatcher := &Dispatcher{
        publisher: sqsPub,
        store:     dynamoStore,
    }
    lambda.Start(dispatcher.Handle)
}