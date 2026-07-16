//go:build integration

package store

import (
	"context"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/ducmanhto/webhook-reliability-platform/internal/domain"
)

func TestDynamoStoreIntegrationFullLifecycle(t *testing.T) {
	endpoint := os.Getenv("DYNAMODB_ENDPOINT")
	if endpoint == "" {
		t.Skip("set DYNAMODB_ENDPOINT=http://localhost:8000 to run DynamoDB integration tests")
	}

	ctx := context.Background()
	tableName := "WebhookPlatformTest_" + strings.ReplaceAll(fmt.Sprintf("%d", time.Now().UnixNano()), "-", "_")
	client := newDynamoClientForTest(t, ctx, endpoint)
	createTestTable(t, ctx, client, tableName)
	t.Cleanup(func() { _, _ = client.DeleteTable(ctx, &dynamodb.DeleteTableInput{TableName: aws.String(tableName)}) })

	s := NewDynamoStoreWithClient(client, tableName)
	now := time.Now().UTC()

	cust := domain.Customer{PK: "CUSTOMER#cust_test", SK: "PROFILE", EntityType: "CUSTOMER", CustomerID: "cust_test", Name: "Test Customer", CreatedAt: domain.NowString(now)}
	key := domain.APIKeyRecord{PK: "APIKEY#hash_test", SK: "PROFILE", EntityType: "API_KEY", CustomerID: "cust_test", Enabled: true, CreatedAt: domain.NowString(now)}
	if err := s.CreateCustomer(ctx, cust, key); err != nil {
		t.Fatalf("CreateCustomer: %v", err)
	}
	gotKey, err := s.GetCustomerByAPIKeyHash(ctx, "hash_test")
	if err != nil || gotKey.CustomerID != "cust_test" || !gotKey.Enabled {
		t.Fatalf("GetCustomerByAPIKeyHash = %+v, %v", gotKey, err)
	}

	ep := domain.Endpoint{PK: "CUSTOMER#cust_test", SK: "ENDPOINT#ep_test", GSI1PK: "ENDPOINT#ep_test", GSI1SK: "METADATA", EntityType: "ENDPOINT", EndpointID: "ep_test", CustomerID: "cust_test", URL: "https://example.com/hook", Secret: "whsec_test", EventTypes: []string{"order.created"}, Enabled: true, CreatedAt: domain.NowString(now), UpdatedAt: domain.NowString(now)}
	if err := s.CreateEndpoint(ctx, ep); err != nil {
		t.Fatalf("CreateEndpoint: %v", err)
	}
	endpoints, err := s.ListEndpoints(ctx, "cust_test")
	if err != nil || len(endpoints) != 1 {
		t.Fatalf("ListEndpoints = %+v, %v", endpoints, err)
	}
	gotEP, err := s.GetEndpoint(ctx, "ep_test")
	if err != nil || gotEP.EndpointID != "ep_test" {
		t.Fatalf("GetEndpoint = %+v, %v", gotEP, err)
	}

	ev := domain.Event{PK: "CUSTOMER#cust_test", SK: "EVENT#evt_test", GSI1PK: "EVENT#evt_test", GSI1SK: "METADATA", EntityType: "EVENT", EventID: "evt_test", CustomerID: "cust_test", Type: "order.created", PayloadJSON: `{"orderId":"ord_123"}`, SchemaVersion: 1, CreatedAt: domain.NowString(now)}
	eventID, created, err := s.CreateEventIdempotently(ctx, ev, "idem_hash", now.Add(24*time.Hour))
	if err != nil || !created || eventID != "evt_test" {
		t.Fatalf("CreateEventIdempotently first = %q %v %v", eventID, created, err)
	}
	eventID, created, err = s.CreateEventIdempotently(ctx, ev, "idem_hash", now.Add(24*time.Hour))
	if err != nil || created || eventID != "evt_test" {
		t.Fatalf("CreateEventIdempotently idempotent = %q %v %v", eventID, created, err)
	}
	gotEvent, err := s.GetEvent(ctx, "evt_test")
	if err != nil || gotEvent.Type != "order.created" {
		t.Fatalf("GetEvent = %+v, %v", gotEvent, err)
	}

	delivery := domain.Delivery{PK: "EVENT#evt_test", SK: "DELIVERY#del_test", GSI1PK: "DELIVERY#del_test", GSI1SK: "METADATA", EntityType: "DELIVERY", DeliveryID: "del_test", EventID: "evt_test", EndpointID: "ep_test", CustomerID: "cust_test", Status: domain.DeliveryPending, AttemptCount: 0, ReplayCount: 0, CreatedAt: domain.NowString(now), UpdatedAt: domain.NowString(now)}
	outbox := domain.OutboxItem{PK: "OUTBOX#out_test", SK: "MESSAGE", EntityType: "OUTBOX", OutboxID: "out_test", DeliveryID: "del_test", MessageJSON: `{"deliveryId":"del_test","attempt":1}`, DelaySeconds: 0, Status: "PENDING", CreatedAt: domain.NowString(now), UpdatedAt: domain.NowString(now)}
	if err := s.CreateDeliveryWithOutbox(ctx, delivery, outbox); err != nil {
		t.Fatalf("CreateDeliveryWithOutbox: %v", err)
	}
	deliveries, err := s.ListDeliveriesForEvent(ctx, "evt_test")
	if err != nil || len(deliveries) != 1 {
		t.Fatalf("ListDeliveriesForEvent = %+v, %v", deliveries, err)
	}
	acquired, err := s.AcquireDeliveryAttempt(ctx, "del_test", 1, 30*time.Second)
	if err != nil || !acquired {
		t.Fatalf("AcquireDeliveryAttempt first = %v, %v", acquired, err)
	}
	acquired, err = s.AcquireDeliveryAttempt(ctx, "del_test", 1, 30*time.Second)
	if err != nil || acquired {
		t.Fatalf("AcquireDeliveryAttempt duplicate = %v, %v", acquired, err)
	}

	delivery.Status = domain.DeliverySucceeded
	delivery.AttemptCount = 1
	delivery.LastStatusCode = 200
	attempt := domain.DeliveryAttempt{PK: "DELIVERY#del_test", SK: "ATTEMPT#000001", EntityType: "DELIVERY_ATTEMPT", DeliveryID: "del_test", Attempt: 1, StatusCode: 200, DurationMS: 12, ResponsePreview: "ok", CreatedAt: domain.NowString(now)}
	if err := s.SaveSuccessfulAttempt(ctx, delivery, attempt); err != nil {
		t.Fatalf("SaveSuccessfulAttempt: %v", err)
	}
	attempts, err := s.ListAttempts(ctx, "del_test")
	if err != nil || len(attempts) != 1 || attempts[0].StatusCode != 200 {
		t.Fatalf("ListAttempts = %+v, %v", attempts, err)
	}

	replayOutbox := domain.OutboxItem{PK: "OUTBOX#out_replay", SK: "MESSAGE", EntityType: "OUTBOX", OutboxID: "out_replay", DeliveryID: "del_test", MessageJSON: `{"deliveryId":"del_test","attempt":2}`, DelaySeconds: 0, Status: "PENDING", CreatedAt: domain.NowString(now), UpdatedAt: domain.NowString(now)}
	if err := s.IncrementReplay(ctx, "del_test", replayOutbox); err != nil {
		t.Fatalf("IncrementReplay: %v", err)
	}
	replayed, err := s.GetDelivery(ctx, "del_test")
	if err != nil || replayed.ReplayCount != 1 || replayed.Status != domain.DeliveryQueued {
		t.Fatalf("replayed delivery = %+v, %v", replayed, err)
	}

	if err := s.MarkOutboxSent(ctx, "OUTBOX#out_test", "MESSAGE"); err != nil {
		t.Fatalf("MarkOutboxSent: %v", err)
	}
	if ok, err := s.IncrementRateLimit(ctx, "cust_test", "2026-07-12T18:00", 1); err != nil || !ok {
		t.Fatalf("IncrementRateLimit first = %v, %v", ok, err)
	}
	if ok, err := s.IncrementRateLimit(ctx, "cust_test", "2026-07-12T18:00", 1); err != nil || ok {
		t.Fatalf("IncrementRateLimit second = %v, %v", ok, err)
	}
}

func newDynamoClientForTest(t *testing.T, ctx context.Context, endpoint string) *dynamodb.Client {
	t.Helper()
	cfg, err := awsconfig.LoadDefaultConfig(ctx,
		awsconfig.WithRegion("us-west-2"),
		awsconfig.WithCredentialsProvider(credentials.NewStaticCredentialsProvider("test", "test", "")),
	)
	if err != nil {
		t.Fatalf("LoadDefaultConfig: %v", err)
	}
	return dynamodb.NewFromConfig(cfg, func(o *dynamodb.Options) {
		o.BaseEndpoint = aws.String(endpoint)
	})
}

func createTestTable(t *testing.T, ctx context.Context, client *dynamodb.Client, tableName string) {
	t.Helper()
	_, err := client.CreateTable(ctx, &dynamodb.CreateTableInput{
		TableName: aws.String(tableName),
		AttributeDefinitions: []types.AttributeDefinition{
			{AttributeName: aws.String("PK"), AttributeType: types.ScalarAttributeTypeS},
			{AttributeName: aws.String("SK"), AttributeType: types.ScalarAttributeTypeS},
			{AttributeName: aws.String("GSI1PK"), AttributeType: types.ScalarAttributeTypeS},
			{AttributeName: aws.String("GSI1SK"), AttributeType: types.ScalarAttributeTypeS},
		},
		KeySchema: []types.KeySchemaElement{
			{AttributeName: aws.String("PK"), KeyType: types.KeyTypeHash},
			{AttributeName: aws.String("SK"), KeyType: types.KeyTypeRange},
		},
		GlobalSecondaryIndexes: []types.GlobalSecondaryIndex{
			{
				IndexName: aws.String("GSI1"),
				KeySchema: []types.KeySchemaElement{
					{AttributeName: aws.String("GSI1PK"), KeyType: types.KeyTypeHash},
					{AttributeName: aws.String("GSI1SK"), KeyType: types.KeyTypeRange},
				},
				Projection:            &types.Projection{ProjectionType: types.ProjectionTypeAll},
				ProvisionedThroughput: &types.ProvisionedThroughput{ReadCapacityUnits: aws.Int64(1), WriteCapacityUnits: aws.Int64(1)},
			},
		},
		ProvisionedThroughput: &types.ProvisionedThroughput{ReadCapacityUnits: aws.Int64(1), WriteCapacityUnits: aws.Int64(1)},
	})
	if err != nil {
		t.Fatalf("CreateTable: %v", err)
	}
}
