package store

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/feature/dynamodb/attributevalue"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/ducmanhto/webhook-reliability-platform/internal/domain"
)

// DynamoStore implements the Store interface using AWS DynamoDB.
type DynamoStore struct {
	client    *dynamodb.Client
	tableName string
}

func NewDynamoStoreWithClient(client *dynamodb.Client, tableName string) *DynamoStore {
    return &DynamoStore{client: client, tableName: tableName}
}

// NewDynamoStore creates a new DynamoDB client and store.
func NewDynamoStore(ctx context.Context, region, tableName, endpoint string) (*DynamoStore, error) {
	cfg, err := awsconfig.LoadDefaultConfig(ctx, awsconfig.WithRegion(region))
	if err != nil {
		return nil, fmt.Errorf("load AWS config: %w", err)
	}
	client := dynamodb.NewFromConfig(cfg, func(o *dynamodb.Options) {
		if endpoint != "" {
			o.BaseEndpoint = aws.String(endpoint)
		}
	})
	return &DynamoStore{
		client:    client,
		tableName: tableName,
	}, nil
}

// ---------------------------------------------------------------------
// Customer & API Key
// ---------------------------------------------------------------------

// GetCustomerByAPIKeyHash retrieves an API key record by its SHA‑256 hash.
func (s *DynamoStore) GetCustomerByAPIKeyHash(ctx context.Context, hash string) (domain.APIKeyRecord, error) {
	pk := "APIKEY#" + hash
	sk := "PROFILE"

	out, err := s.client.GetItem(ctx, &dynamodb.GetItemInput{
		TableName: aws.String(s.tableName),
		Key: map[string]types.AttributeValue{
			"PK": &types.AttributeValueMemberS{Value: pk},
			"SK": &types.AttributeValueMemberS{Value: sk},
		},
	})
	if err != nil {
		return domain.APIKeyRecord{}, fmt.Errorf("GetItem failed: %w", err)
	}
	if out.Item == nil {
		return domain.APIKeyRecord{}, ErrNotFound
	}

	var record domain.APIKeyRecord
	if err := attributevalue.UnmarshalMap(out.Item, &record); err != nil {
		return domain.APIKeyRecord{}, fmt.Errorf("unmarshal failed: %w", err)
	}
	return record, nil
}

// CreateCustomer atomically creates a customer profile and its API key.
// Uses a transaction so that either both items exist or neither.
func (s *DynamoStore) CreateCustomer(ctx context.Context, cust domain.Customer, key domain.APIKeyRecord) error {
	custItem, err := attributevalue.MarshalMap(cust)
	if err != nil {
		return fmt.Errorf("marshal customer: %w", err)
	}
	keyItem, err := attributevalue.MarshalMap(key)
	if err != nil {
		return fmt.Errorf("marshal API key: %w", err)
	}

	_, err = s.client.TransactWriteItems(ctx, &dynamodb.TransactWriteItemsInput{
		TransactItems: []types.TransactWriteItem{
			{
				Put: &types.Put{
					TableName: aws.String(s.tableName),
					Item:      custItem,
				},
			},
			{
				Put: &types.Put{
					TableName: aws.String(s.tableName),
					Item:      keyItem,
				},
			},
		},
	})
	if err != nil {
		return fmt.Errorf("TransactWriteItems failed: %w", err)
	}
	return nil
}

// ---------------------------------------------------------------------
// Endpoints
// ---------------------------------------------------------------------

// CreateEndpoint stores a new webhook endpoint.
func (s *DynamoStore) CreateEndpoint(ctx context.Context, ep domain.Endpoint) error {
	item, err := attributevalue.MarshalMap(ep)
	if err != nil {
		return fmt.Errorf("marshal endpoint: %w", err)
	}
	_, err = s.client.PutItem(ctx, &dynamodb.PutItemInput{
		TableName: aws.String(s.tableName),
		Item:      item,
	})
	if err != nil {
		return fmt.Errorf("PutItem failed: %w", err)
	}
	return nil
}

// ListEndpoints returns all endpoints for a customer (excluding soft‑deleted).
// Uses the base table PK and SK prefix.
func (s *DynamoStore) ListEndpoints(ctx context.Context, customerID string) ([]domain.Endpoint, error) {
	pk := "CUSTOMER#" + customerID
	prefix := "ENDPOINT#"

	out, err := s.client.Query(ctx, &dynamodb.QueryInput{
		TableName: aws.String(s.tableName),
		KeyConditionExpression: aws.String("PK = :pk AND begins_with(SK, :prefix)"),
		ExpressionAttributeValues: map[string]types.AttributeValue{
			":pk":     &types.AttributeValueMemberS{Value: pk},
			":prefix": &types.AttributeValueMemberS{Value: prefix},
		},
	})
	if err != nil {
		return nil, fmt.Errorf("Query failed: %w", err)
	}

	var endpoints []domain.Endpoint
	for _, item := range out.Items {
		var ep domain.Endpoint
		if err := attributevalue.UnmarshalMap(item, &ep); err != nil {
			return nil, fmt.Errorf("unmarshal endpoint: %w", err)
		}
		// Filter out soft‑deleted endpoints.
		if ep.DeletedAt == nil {
			endpoints = append(endpoints, ep)
		}
	}
	return endpoints, nil
}

// GetEndpoint retrieves an endpoint by its ID using the GSI.
func (s *DynamoStore) GetEndpoint(ctx context.Context, endpointID string) (domain.Endpoint, error) {
	gsi1pk := "ENDPOINT#" + endpointID
	gsi1sk := "METADATA"

	out, err := s.client.Query(ctx, &dynamodb.QueryInput{
		TableName: aws.String(s.tableName),
		IndexName: aws.String("GSI1"),
		KeyConditionExpression: aws.String("GSI1PK = :gsi1pk AND GSI1SK = :gsi1sk"),
		ExpressionAttributeValues: map[string]types.AttributeValue{
			":gsi1pk": &types.AttributeValueMemberS{Value: gsi1pk},
			":gsi1sk": &types.AttributeValueMemberS{Value: gsi1sk},
		},
	})
	if err != nil {
		return domain.Endpoint{}, fmt.Errorf("Query GSI failed: %w", err)
	}
	if len(out.Items) == 0 {
		return domain.Endpoint{}, ErrNotFound
	}

	var ep domain.Endpoint
	if err := attributevalue.UnmarshalMap(out.Items[0], &ep); err != nil {
		return domain.Endpoint{}, fmt.Errorf("unmarshal endpoint: %w", err)
	}
	// If soft‑deleted, treat as not found.
	if ep.DeletedAt != nil {
		return domain.Endpoint{}, ErrNotFound
	}
	return ep, nil
}

// DeleteEndpoint soft‑deletes an endpoint by setting DeletedAt.
// Condition ensures the endpoint exists and is not already deleted.
func (s *DynamoStore) DeleteEndpoint(ctx context.Context, endpointID string) error {
	// First get the full item to know its PK/SK.
	ep, err := s.GetEndpoint(ctx, endpointID)
	if err != nil {
		return err
	}
	now := time.Now().UTC()
	_, err = s.client.UpdateItem(ctx, &dynamodb.UpdateItemInput{
		TableName: aws.String(s.tableName),
		Key: map[string]types.AttributeValue{
			"PK": &types.AttributeValueMemberS{Value: ep.PK},
			"SK": &types.AttributeValueMemberS{Value: ep.SK},
		},
		UpdateExpression: aws.String("SET deletedAt = :now"),
		ConditionExpression: aws.String("attribute_not_exists(deletedAt)"),
		ExpressionAttributeValues: map[string]types.AttributeValue{
			":now": &types.AttributeValueMemberS{Value: now.Format(time.RFC3339Nano)},
		},
	})
	if err != nil {
		var ccfe *types.ConditionalCheckFailedException
		if errors.As(err, &ccfe) {
			return ErrNotFound // already deleted or doesn't exist
		}
		return fmt.Errorf("UpdateItem failed: %w", err)
	}
	return nil
}

// ---------------------------------------------------------------------
// Events & Idempotency
// ---------------------------------------------------------------------

// CreateEventIdempotently creates an event and an idempotency record in one transaction.
// The idempotency record has a condition that it must not exist.
// If the condition fails, we read the existing record and return its eventID.
func (s *DynamoStore) CreateEventIdempotently(
	ctx context.Context,
	event domain.Event,
	idempotencyHash string,
	expiresAt time.Time,
) (string, bool, error) {

	// 1. Marshal the event item.
	eventItem, err := attributevalue.MarshalMap(event)
	if err != nil {
		return "", false, fmt.Errorf("marshal event: %w", err)
	}

	// 2. Build the idempotency item with expiration TTL.
	idemItem := map[string]types.AttributeValue{
		"PK":        &types.AttributeValueMemberS{Value: "CUSTOMER#" + event.CustomerID},
		"SK":        &types.AttributeValueMemberS{Value: "IDEMPOTENCY#" + idempotencyHash},
		"eventId":   &types.AttributeValueMemberS{Value: event.EventID},
		"expiresAt": &types.AttributeValueMemberN{Value: fmt.Sprintf("%d", expiresAt.Unix())},
	}

	// 3. Execute transaction.
	_, err = s.client.TransactWriteItems(ctx, &dynamodb.TransactWriteItemsInput{
		TransactItems: []types.TransactWriteItem{
			// Put the event.
			{
				Put: &types.Put{
					TableName: aws.String(s.tableName),
					Item:      eventItem,
				},
			},
			// Put the idempotency record with condition.
			{
				Put: &types.Put{
					TableName: aws.String(s.tableName),
					Item:      idemItem,
					ConditionExpression: aws.String("attribute_not_exists(PK)"),
				},
			},
		},
	})

	// 4. Handle the result.
	if err == nil {
		// Successful creation.
		return event.EventID, true, nil
	}

	// Check if the transaction failed because of the idempotency condition.
	var tce *types.TransactionCanceledException
	if errors.As(err, &tce) {
		// The condition failed means the idempotency record already exists.
		// We need to read the existing idempotency record to get the original event ID.
		existing, getErr := s.client.GetItem(ctx, &dynamodb.GetItemInput{
			TableName: aws.String(s.tableName),
			Key: map[string]types.AttributeValue{
				"PK": &types.AttributeValueMemberS{Value: "CUSTOMER#" + event.CustomerID},
				"SK": &types.AttributeValueMemberS{Value: "IDEMPOTENCY#" + idempotencyHash},
			},
		})
		if getErr != nil {
			return "", false, fmt.Errorf("transaction failed but could not read idempotency record: %w", getErr)
		}
		if existing.Item == nil {
			return "", false, ErrConditionFailed // should not happen
		}
		// Extract the eventId from the idempotency item.
		eventIDAttr, ok := existing.Item["eventId"]
		if !ok {
			return "", false, errors.New("idempotency record missing eventId")
		}
		evtID, ok := eventIDAttr.(*types.AttributeValueMemberS)
		if !ok {
			return "", false, errors.New("eventId is not a string")
		}
		return evtID.Value, false, nil
	}

	// Some other error.
	return "", false, fmt.Errorf("TransactWriteItems failed: %w", err)
}

// GetEvent retrieves an event by its ID using the GSI.
func (s *DynamoStore) GetEvent(ctx context.Context, eventID string) (domain.Event, error) {
	gsi1pk := "EVENT#" + eventID
	gsi1sk := "METADATA"

	out, err := s.client.Query(ctx, &dynamodb.QueryInput{
		TableName: aws.String(s.tableName),
		IndexName: aws.String("GSI1"),
		KeyConditionExpression: aws.String("GSI1PK = :gsi1pk AND GSI1SK = :gsi1sk"),
		ExpressionAttributeValues: map[string]types.AttributeValue{
			":gsi1pk": &types.AttributeValueMemberS{Value: gsi1pk},
			":gsi1sk": &types.AttributeValueMemberS{Value: gsi1sk},
		},
	})
	if err != nil {
		return domain.Event{}, fmt.Errorf("Query GSI failed: %w", err)
	}
	if len(out.Items) == 0 {
		return domain.Event{}, ErrNotFound
	}
	var event domain.Event
	if err := attributevalue.UnmarshalMap(out.Items[0], &event); err != nil {
		return domain.Event{}, fmt.Errorf("unmarshal event: %w", err)
	}
	return event, nil
}

// ---------------------------------------------------------------------
// Deliveries & Outbox
// ---------------------------------------------------------------------

// CreateDeliveryWithOutbox atomically writes a delivery and its outbox item.
// Uses a transaction. This is the core of the transactional outbox pattern.
func (s *DynamoStore) CreateDeliveryWithOutbox(ctx context.Context, delivery domain.Delivery, outbox domain.OutboxItem) error {
	deliveryItem, err := attributevalue.MarshalMap(delivery)
	if err != nil {
		return fmt.Errorf("marshal delivery: %w", err)
	}
	outboxItem, err := attributevalue.MarshalMap(outbox)
	if err != nil {
		return fmt.Errorf("marshal outbox: %w", err)
	}

	_, err = s.client.TransactWriteItems(ctx, &dynamodb.TransactWriteItemsInput{
		TransactItems: []types.TransactWriteItem{
			{Put: &types.Put{TableName: aws.String(s.tableName), Item: deliveryItem}},
			{Put: &types.Put{TableName: aws.String(s.tableName), Item: outboxItem}},
		},
	})
	if err != nil {
		return fmt.Errorf("TransactWriteItems failed: %w", err)
	}
	return nil
}

// GetDelivery retrieves a delivery by its ID using the GSI.
func (s *DynamoStore) GetDelivery(ctx context.Context, deliveryID string) (domain.Delivery, error) {
	gsi1pk := "DELIVERY#" + deliveryID
	gsi1sk := "METADATA"

	out, err := s.client.Query(ctx, &dynamodb.QueryInput{
		TableName: aws.String(s.tableName),
		IndexName: aws.String("GSI1"),
		KeyConditionExpression: aws.String("GSI1PK = :gsi1pk AND GSI1SK = :gsi1sk"),
		ExpressionAttributeValues: map[string]types.AttributeValue{
			":gsi1pk": &types.AttributeValueMemberS{Value: gsi1pk},
			":gsi1sk": &types.AttributeValueMemberS{Value: gsi1sk},
		},
	})
	if err != nil {
		return domain.Delivery{}, fmt.Errorf("Query GSI failed: %w", err)
	}
	if len(out.Items) == 0 {
		return domain.Delivery{}, ErrNotFound
	}
	var delivery domain.Delivery
	if err := attributevalue.UnmarshalMap(out.Items[0], &delivery); err != nil {
		return domain.Delivery{}, fmt.Errorf("unmarshal delivery: %w", err)
	}
	return delivery, nil
}

// ListDeliveriesForEvent returns all deliveries belonging to an event.
func (s *DynamoStore) ListDeliveriesForEvent(ctx context.Context, eventID string) ([]domain.Delivery, error) {
	pk := "EVENT#" + eventID
	prefix := "DELIVERY#"

	out, err := s.client.Query(ctx, &dynamodb.QueryInput{
		TableName: aws.String(s.tableName),
		KeyConditionExpression: aws.String("PK = :pk AND begins_with(SK, :prefix)"),
		ExpressionAttributeValues: map[string]types.AttributeValue{
			":pk":     &types.AttributeValueMemberS{Value: pk},
			":prefix": &types.AttributeValueMemberS{Value: prefix},
		},
	})
	if err != nil {
		return nil, fmt.Errorf("Query failed: %w", err)
	}
	var deliveries []domain.Delivery
	for _, item := range out.Items {
		var d domain.Delivery
		if err := attributevalue.UnmarshalMap(item, &d); err != nil {
			return nil, fmt.Errorf("unmarshal delivery: %w", err)
		}
		deliveries = append(deliveries, d)
	}
	return deliveries, nil
}

// AcquireDeliveryAttempt conditionally updates the delivery to claim the next attempt.
// This ensures idempotency: an attempt N can only be claimed if the current attemptCount < N.
// We also set a leaseUntil timestamp for crash recovery.
func (s *DynamoStore) AcquireDeliveryAttempt(
	ctx context.Context,
	deliveryID string,
	attempt int,
	leaseDuration time.Duration,
) (bool, error) {

	// We need the base PK/SK of the delivery item. Fetch it via GSI first.
	delivery, err := s.GetDelivery(ctx, deliveryID)
	if err != nil {
		return false, fmt.Errorf("GetDelivery: %w", err)
	}

	now := time.Now().UTC()
	leaseUntil := now.Add(leaseDuration)

	update := &dynamodb.UpdateItemInput{
		TableName: aws.String(s.tableName),
		Key: map[string]types.AttributeValue{
			"PK": &types.AttributeValueMemberS{Value: delivery.PK},
			"SK": &types.AttributeValueMemberS{Value: delivery.SK},
		},
		UpdateExpression: aws.String(`
			SET #status = :delivering,
			    attemptCount = :attempt,
			    updatedAt = :now,
			    leaseUntil = :lease
		`),
		// Condition: no attemptCount yet OR current attemptCount < new attempt.
		ConditionExpression: aws.String("attribute_not_exists(attemptCount) OR attemptCount < :attempt"),
		ExpressionAttributeNames: map[string]string{
			"#status": "status",
		},
		ExpressionAttributeValues: map[string]types.AttributeValue{
			":delivering": &types.AttributeValueMemberS{Value: string(domain.DeliveryDelivering)},
			":attempt":    &types.AttributeValueMemberN{Value: fmt.Sprintf("%d", attempt)},
			":now":        &types.AttributeValueMemberS{Value: domain.NowString(now)},
			":lease":      &types.AttributeValueMemberS{Value: domain.NowString(leaseUntil)},
		},
	}

	_, err = s.client.UpdateItem(ctx, update)
	if err != nil {
		// Check if the condition failed (duplicate or stale attempt).
		var ccfe *types.ConditionalCheckFailedException
		if errors.As(err, &ccfe) {
			// Condition failed: this attempt is stale or duplicate.
			return false, nil
		}
		return false, fmt.Errorf("UpdateItem failed: %w", err)
	}
	return true, nil
}

// SaveSuccessfulAttempt atomically records a successful HTTP attempt and updates the delivery.
// Uses a transaction. The attempt item has a condition that it must not exist (idempotency).
func (s *DynamoStore) SaveSuccessfulAttempt(
	ctx context.Context,
	delivery domain.Delivery,
	attempt domain.DeliveryAttempt,
) error {

	attemptItem, err := attributevalue.MarshalMap(attempt)
	if err != nil {
		return fmt.Errorf("marshal attempt: %w", err)
	}

	now := time.Now().UTC()

	// We need PK/SK of the delivery. They are already populated in the delivery struct.
	transact := &dynamodb.TransactWriteItemsInput{
		TransactItems: []types.TransactWriteItem{
			// Put the attempt, with condition that it doesn't already exist.
			{
				Put: &types.Put{
					TableName: aws.String(s.tableName),
					Item:      attemptItem,
					ConditionExpression: aws.String("attribute_not_exists(PK)"),
				},
			},
			// Update the delivery status.
			{
				Update: &types.Update{
					TableName: aws.String(s.tableName),
					Key: map[string]types.AttributeValue{
						"PK": &types.AttributeValueMemberS{Value: delivery.PK},
						"SK": &types.AttributeValueMemberS{Value: delivery.SK},
					},
					UpdateExpression: aws.String(`
						SET #status = :status,
						    attemptCount = :attempt,
						    lastStatusCode = :statusCode,
						    lastError = :error,
						    updatedAt = :now
						REMOVE leaseUntil
					`),
					ExpressionAttributeNames: map[string]string{
						"#status": "status",
					},
					ExpressionAttributeValues: map[string]types.AttributeValue{
						":status":     &types.AttributeValueMemberS{Value: string(delivery.Status)},
						":attempt":    &types.AttributeValueMemberN{Value: fmt.Sprintf("%d", delivery.AttemptCount)},
						":statusCode": &types.AttributeValueMemberN{Value: fmt.Sprintf("%d", delivery.LastStatusCode)},
						":error":      &types.AttributeValueMemberS{Value: ""},
						":now":        &types.AttributeValueMemberS{Value: domain.NowString(now)},
					},
				},
			},
		},
	}

	_, err = s.client.TransactWriteItems(ctx, transact)
	if err != nil {
		var tce *types.TransactionCanceledException
		if errors.As(err, &tce) {
			// The attempt condition failed – this means a duplicate attempt.
			// We ignore it (idempotent).
			return nil
		}
		return fmt.Errorf("TransactWriteItems failed: %w", err)
	}
	return nil
}

// SaveFailedAttemptWithRetry records a failed attempt and optionally schedules a retry via a new outbox item.
// If nextOutbox is nil, no retry will be scheduled (permanent failure or exhaustion).
func (s *DynamoStore) SaveFailedAttemptWithRetry(
	ctx context.Context,
	delivery domain.Delivery,
	attempt domain.DeliveryAttempt,
	nextOutbox *domain.OutboxItem,
) error {

	attemptItem, err := attributevalue.MarshalMap(attempt)
	if err != nil {
		return fmt.Errorf("marshal attempt: %w", err)
	}

	now := time.Now().UTC()

	// Build the transaction items.
	transactItems := []types.TransactWriteItem{
		// Put the attempt with condition.
		{
			Put: &types.Put{
				TableName: aws.String(s.tableName),
				Item:      attemptItem,
				ConditionExpression: aws.String("attribute_not_exists(PK)"),
			},
		},
		// Update the delivery.
		{
			Update: &types.Update{
				TableName: aws.String(s.tableName),
				Key: map[string]types.AttributeValue{
					"PK": &types.AttributeValueMemberS{Value: delivery.PK},
					"SK": &types.AttributeValueMemberS{Value: delivery.SK},
				},
				UpdateExpression: aws.String(`
					SET #status = :status,
					    attemptCount = :attempt,
					    lastStatusCode = :statusCode,
					    lastError = :error,
					    updatedAt = :now
					REMOVE leaseUntil
				`),
				ExpressionAttributeNames: map[string]string{
					"#status": "status",
				},
				ExpressionAttributeValues: map[string]types.AttributeValue{
					":status":     &types.AttributeValueMemberS{Value: string(delivery.Status)},
					":attempt":    &types.AttributeValueMemberN{Value: fmt.Sprintf("%d", delivery.AttemptCount)},
					":statusCode": &types.AttributeValueMemberN{Value: fmt.Sprintf("%d", delivery.LastStatusCode)},
					":error":      &types.AttributeValueMemberS{Value: delivery.LastError},
					":now":        &types.AttributeValueMemberS{Value: domain.NowString(now)},
				},
			},
		},
	}

	// If a retry outbox is provided, add it to the transaction.
	if nextOutbox != nil {
		outboxItem, err := attributevalue.MarshalMap(*nextOutbox)
		if err != nil {
			return fmt.Errorf("marshal outbox: %w", err)
		}
		transactItems = append(transactItems, types.TransactWriteItem{
			Put: &types.Put{
				TableName: aws.String(s.tableName),
				Item:      outboxItem,
			},
		})
	}

	_, err = s.client.TransactWriteItems(ctx, &dynamodb.TransactWriteItemsInput{
		TransactItems: transactItems,
	})
	if err != nil {
		var tce *types.TransactionCanceledException
		if errors.As(err, &tce) {
			// Duplicate attempt – ignore idempotently.
			return nil
		}
		return fmt.Errorf("TransactWriteItems failed: %w", err)
	}
	return nil
}

func (s *DynamoStore) ListAttempts(ctx context.Context, deliveryID string) ([]domain.DeliveryAttempt, error) {
    out, err := s.client.Query(ctx, &dynamodb.QueryInput{
        TableName:              aws.String(s.tableName),
        KeyConditionExpression: aws.String("PK = :pk AND begins_with(SK, :sk)"),
        ExpressionAttributeValues: map[string]types.AttributeValue{
            ":pk": &types.AttributeValueMemberS{Value: "DELIVERY#" + deliveryID},
            ":sk": &types.AttributeValueMemberS{Value: "ATTEMPT#"},
        },
    })
    if err != nil {
        return nil, err
    }
    var attempts []domain.DeliveryAttempt
    for _, item := range out.Items {
        var a domain.DeliveryAttempt
        if err := attributevalue.UnmarshalMap(item, &a); err != nil {
            return nil, err
        }
        attempts = append(attempts, a)
    }
    return attempts, nil
}

// ---------------------------------------------------------------------
// Replay
// ---------------------------------------------------------------------

// IncrementReplay increments the replay count, updates status to QUEUED, and creates an outbox item.
// Uses a transaction to ensure atomicity.
func (s *DynamoStore) IncrementReplay(ctx context.Context, deliveryID string, outbox domain.OutboxItem) error {
	// First get the delivery to know its PK/SK.
	delivery, err := s.GetDelivery(ctx, deliveryID)
	if err != nil {
		return err
	}

	now := time.Now().UTC()
	outboxItem, err := attributevalue.MarshalMap(outbox)
	if err != nil {
		return fmt.Errorf("marshal outbox: %w", err)
	}

	_, err = s.client.TransactWriteItems(ctx, &dynamodb.TransactWriteItemsInput{
		TransactItems: []types.TransactWriteItem{
			// Put the outbox item.
			{
				Put: &types.Put{
					TableName: aws.String(s.tableName),
					Item:      outboxItem,
				},
			},
			// Update the delivery: increment replayCount and set status to QUEUED.
			{
				Update: &types.Update{
					TableName: aws.String(s.tableName),
					Key: map[string]types.AttributeValue{
						"PK": &types.AttributeValueMemberS{Value: delivery.PK},
						"SK": &types.AttributeValueMemberS{Value: delivery.SK},
					},
					UpdateExpression: aws.String(`
						ADD replayCount :inc
						SET #status = :queued, updatedAt = :now
					`),
					ExpressionAttributeNames: map[string]string{
						"#status": "status",
					},
					ExpressionAttributeValues: map[string]types.AttributeValue{
						":inc":    &types.AttributeValueMemberN{Value: "1"},
						":queued": &types.AttributeValueMemberS{Value: string(domain.DeliveryQueued)},
						":now":    &types.AttributeValueMemberS{Value: domain.NowString(now)},
					},
				},
			},
		},
	})
	if err != nil {
		return fmt.Errorf("TransactWriteItems for replay failed: %w", err)
	}
	return nil
}

// ---------------------------------------------------------------------
// Rate Limiting (Fixed Window)
// ---------------------------------------------------------------------

// IncrementRateLimit increments the request count for a customer in a given time window.
// If the limit is exceeded (or would be exceeded), it returns false.
func (s *DynamoStore) IncrementRateLimit(ctx context.Context, customerID, window string, limit int) (bool, error) {
	pk := "RATELIMIT#" + customerID
	sk := "WINDOW#" + window

	update := &dynamodb.UpdateItemInput{
		TableName: aws.String(s.tableName),
		Key: map[string]types.AttributeValue{
			"PK": &types.AttributeValueMemberS{Value: pk},
			"SK": &types.AttributeValueMemberS{Value: sk},
		},
		UpdateExpression: aws.String("ADD requestCount :inc"),
		// Condition: no record yet OR current count < limit.
		ConditionExpression: aws.String("attribute_not_exists(requestCount) OR requestCount < :limit"),
		ExpressionAttributeValues: map[string]types.AttributeValue{
			":inc":   &types.AttributeValueMemberN{Value: "1"},
			":limit": &types.AttributeValueMemberN{Value: fmt.Sprintf("%d", limit)},
		},
	}

	_, err := s.client.UpdateItem(ctx, update)
	if err != nil {
		var ccfe *types.ConditionalCheckFailedException
		if errors.As(err, &ccfe) {
			// Rate limit exceeded.
			return false, nil
		}
		return false, fmt.Errorf("UpdateItem failed: %w", err)
	}
	return true, nil
}

// ---------------------------------------------------------------------
// Dispatcher
// ---------------------------------------------------------------------

// MarkOutboxSent updates the outbox item status to "SENT" only if it is still "PENDING".
// This prevents double‑processing of the same outbox item.
func (s *DynamoStore) MarkOutboxSent(ctx context.Context, pk, sk string) error {
	now := time.Now().UTC()
	_, err := s.client.UpdateItem(ctx, &dynamodb.UpdateItemInput{
		TableName: aws.String(s.tableName),
		Key: map[string]types.AttributeValue{
			"PK": &types.AttributeValueMemberS{Value: pk},
			"SK": &types.AttributeValueMemberS{Value: sk},
		},
		UpdateExpression: aws.String("SET #status = :sent, updatedAt = :now"),
		ConditionExpression: aws.String("#status = :pending"),
		ExpressionAttributeNames: map[string]string{
			"#status": "status",
		},
		ExpressionAttributeValues: map[string]types.AttributeValue{
			":sent":    &types.AttributeValueMemberS{Value: "SENT"},
			":pending": &types.AttributeValueMemberS{Value: "PENDING"},
			":now":     &types.AttributeValueMemberS{Value: domain.NowString(now)},
		},
	})
	if err != nil {
		var ccfe *types.ConditionalCheckFailedException
		if errors.As(err, &ccfe) {
			// Status is already SENT (or not PENDING) – we consider it done.
			return nil
		}
		return fmt.Errorf("UpdateItem failed: %w", err)
	}
	return nil
}