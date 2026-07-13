package domain

import (
    "time"
)

// Identifies a tenant
type Customer struct {
    PK         string `dynamodbav:"PK"`
    SK         string `dynamodbav:"SK"`
    EntityType string `dynamodbav:"entityType"`
    CustomerID string `dynamodbav:"customerID"`
    Name       string `dynamodbav:"name"`
    CreatedAt  string `dynamodbav:"createdAt"`
}

// Hashed API key used for authentication
type APIKeyRecord struct {
    PK         string `dynamodbav:"PK"`
    SK         string `dynamodbav:"SK"`
    EntityType string `dynamodbav:"entityType"`
    CustomerID string `dynamodbav:"customerID"`
    Enabled    bool   `dynamodbav:"enabled"`
    CreatedAt  string `dynamodbav:"createdAt"`
}

// A customer's webhook URL with subscriptions
type Endpoint struct {
    PK           string     `dynamodbav:"PK"`
    SK           string     `dynamodbav:"SK"`
    GSI1PK       string     `dynamodbav:"GSI1PK"`
    GSI1SK       string     `dynamodbav:"GSI1SK"`
    EntityType   string     `dynamodbav:"entityType"`
    EndpointID   string     `dynamodbav:"endpointID"`
    CustomerID   string     `dynamodbav:"customerID"`
    URL          string     `dynamodbav:"url"`
    Secret       string     `dynamodbav:"secret"`          // shared secret for HMAC
    EventTypes   []string   `dynamodbav:"eventTypes"`
    Enabled      bool       `dynamodbav:"enabled"`
    CreatedAt    string     `dynamodbav:"createdAt"`
    UpdatedAt    string     `dynamodbav:"updatedAt"`
    DeletedAt    *time.Time `dynamodbav:"deletedAt,omitempty"` // soft delete
    RetryConfig  *RetryConfig `dynamodbav:"retryConfig,omitempty"`
}

// per‑endpoint overrides 
type RetryConfig struct {
    MaxAttempts      int     `json:"maxAttempts"`
    InitialDelaySec  int     `json:"initialDelaySec"`
    MaxDelaySec      int     `json:"maxDelaySec"`
    BackoffFactor    float64 `json:"backoffFactor"`
    RetryableStatuses []int  `json:"retryableStatuses"`
}

// Business fact published by the customer
type Event struct {
    PK             string                 `dynamodbav:"PK"`
    SK             string                 `dynamodbav:"SK"`
    GSI1PK         string                 `dynamodbav:"GSI1PK"`
    GSI1SK         string                 `dynamodbav:"GSI1SK"`
    EntityType     string                 `dynamodbav:"entityType"`
    EventID        string                 `dynamodbav:"eventID"`
    CustomerID     string                 `dynamodbav:"customerID"`
    Type           string                 `dynamodbav:"eventType"`
    PayloadJSON    string                 `dynamodbav:"payloadJSON"` // raw JSON string
    SchemaVersion  int                    `dynamodbav:"schemaVersion"` // for future evolution
    Metadata       map[string]interface{} `dynamodbav:"metadata"`
    CreatedAt      string                 `dynamodbav:"createdAt"`
}

// enum for delivery lifecycle
type DeliveryStatus string

const (
    DeliveryPending    DeliveryStatus = "PENDING"
    DeliveryQueued     DeliveryStatus = "QUEUED"
    DeliveryDelivering DeliveryStatus = "DELIVERING"
    DeliveryRetrying   DeliveryStatus = "RETRYING"
    DeliverySucceeded  DeliveryStatus = "SUCCEEDED"
    DeliveryFailed     DeliveryStatus = "FAILED"
    DeliveryExhausted  DeliveryStatus = "EXHAUSTED"
)

// One event sent to one endpoint
type Delivery struct {
    PK              string         `dynamodbav:"PK"`
    SK              string         `dynamodbav:"SK"`
    GSI1PK          string         `dynamodbav:"GSI1PK"`
    GSI1SK          string         `dynamodbav:"GSI1SK"`
    EntityType      string         `dynamodbav:"entityType"`
    DeliveryID      string         `dynamodbav:"deliveryID"`
    EventID         string         `dynamodbav:"eventID"`
    EndpointID      string         `dynamodbav:"endpointID"`
    CustomerID      string         `dynamodbav:"customerID"`
    Status          DeliveryStatus `dynamodbav:"status"`
    AttemptCount    int            `dynamodbav:"attemptCount"`
    ReplayCount     int            `dynamodbav:"replayCount"`
    LastStatusCode  int            `dynamodbav:"lastStatusCode,omitempty"`
    LastError       string         `dynamodbav:"lastError,omitempty"`
    CreatedAt       string         `dynamodbav:"createdAt"`
    UpdatedAt       string         `dynamodbav:"updatedAt"`
    LeaseUntil      *time.Time     `dynamodbav:"leaseUntil,omitempty"` // for crash recovery
}

type DeliveryAttempt struct {
    PK              string `dynamodbav:"PK"`
    SK              string `dynamodbav:"SK"`
    EntityType      string `dynamodbav:"entityType"`
    DeliveryID      string `dynamodbav:"deliveryID"`
    Attempt         int    `dynamodbav:"attempt"`
    StatusCode      int    `dynamodbav:"statusCode,omitempty"`
    Error           string `dynamodbav:"error,omitempty"`
    DurationMS      int64  `dynamodbav:"durationMS"`
    ResponsePreview string `dynamodbav:"responsePreview,omitempty"`
    CreatedAt       string `dynamodbav:"createdAt"`
}

// Minimal payload sent via SQS (or inline)
type QueueMessage struct {
    DeliveryID string `json:"deliveryId"`
    EventID    string `json:"eventId"`
    EndpointID string `json:"endpointId"`
    CustomerID string `json:"customerId"`
    Attempt    int    `json:"attempt"`
}

// Record to publish to queue
type OutboxItem struct {
    PK           string `dynamodbav:"PK"`
    SK           string `dynamodbav:"SK"`
    EntityType   string `dynamodbav:"entityType"`
    OutboxID     string `dynamodbav:"outboxID"`
    DeliveryID   string `dynamodbav:"deliveryID"`
    MessageJSON  string `dynamodbav:"messageJSON"`
    DelaySeconds int32  `dynamodbav:"delaySeconds"`
    Status       string `dynamodbav:"status"` // "PENDING" or "SENT"
    CreatedAt    string `dynamodbav:"createdAt"`
    UpdatedAt    string `dynamodbav:"updatedAt"`
}

// The JSON sent to the endpoint
type WebhookEnvelope struct {
    ID        string          `json:"id"`
    Type      string          `json:"type"`
    CreatedAt string          `json:"createdAt"`
    Data      json.RawMessage `json:"data"`
}

// Timestamps formatting
func NowString(t time.Time) string {
    return t.UTC().Format(time.RFC3339Nano)
}