package main

import (
    "context"
    "encoding/json"
    "log"
    "time"
    "github.com/aws/aws-lambda-go/events"
    "github.com/aws/aws-lambda-go/lambda"
    "github.com/aws/aws-sdk-go-v2/config"
    "github.com/aws/aws-sdk-go-v2/service/dynamodb"
    "github.com/ducmanhto/webhook-reliability-platform/internal/config"
    "github.com/ducmanhto/webhook-reliability-platform/internal/delivery"
    "github.com/ducmanhto/webhook-reliability-platform/internal/domain"
    "github.com/ducmanhto/webhook-reliability-platform/internal/store"
)

type WorkerLambda struct {
    worker *delivery.Worker
}

func (wl *WorkerLambda) Handle(ctx context.Context, event events.SQSEvent) (events.SQSEventResponse, error) {
    var failures []events.SQSBatchItemFailure
    for _, record := range event.Records {
        var msg domain.QueueMessage
        if err := json.Unmarshal([]byte(record.Body), &msg); err != nil {
            failures = append(failures, events.SQSBatchItemFailure{ItemIdentifier: record.MessageId})
            continue
        }
        if err := wl.worker.Process(ctx, msg); err != nil {
            log.Printf("Processing failed for message %s: %v", record.MessageId, err)
            failures = append(failures, events.SQSBatchItemFailure{ItemIdentifier: record.MessageId})
        }
    }
    return events.SQSEventResponse{BatchItemFailures: failures}, nil
}

func main() {
    cfg, _ := config.Load()
    awsCfg, _ := config.LoadDefaultConfig(context.Background())
    dynamoClient := dynamodb.NewFromConfig(awsCfg)
    dynamoStore := store.NewDynamoStoreWithClient(dynamoClient, cfg.TableName)
    worker := delivery.NewWorker(dynamoStore, time.Duration(cfg.HTTPTimeoutSeconds)*time.Second, cfg.MaxAttempts)
    wl := &WorkerLambda{worker: worker}
    lambda.Start(wl.Handle)
}