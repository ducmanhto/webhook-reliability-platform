package publisher

import (
    "context"
    "fmt"
    "github.com/aws/aws-sdk-go-v2/aws"
    "github.com/aws/aws-sdk-go-v2/service/sqs"
)

type SQSPublisher struct {
    client   *sqs.Client
    queueURL string
}

func NewSQSPublisher(client *sqs.Client, queueURL string) *SQSPublisher {
    return &SQSPublisher{client: client, queueURL: queueURL}
}

func (p *SQSPublisher) Publish(ctx context.Context, body string, delaySeconds int32) error {
    _, err := p.client.SendMessage(ctx, &sqs.SendMessageInput{
        QueueUrl:     aws.String(p.queueURL),
        MessageBody:  aws.String(body),
        DelaySeconds: delaySeconds,
    })
    if err != nil {
        return fmt.Errorf("send SQS message: %w", err)
    }
    return nil
}