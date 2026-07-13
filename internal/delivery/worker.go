package delivery

import (
    "bytes"
    "context"
    "encoding/json"
    "fmt"
    "io"
    "net/http"
    "strconv"
    "time"
    "github.com/ducmanhto/webhook-reliability-platform/internal/domain"
    "github.com/ducmanhto/webhook-reliability-platform/internal/ids"
    "github.com/ducmanhto/webhook-reliability-platform/internal/store"
)

type Worker struct {
    store       store.Store
    client      *http.Client
    maxAttempts int
    now         func() time.Time
}

func NewWorker(s store.Store, timeout time.Duration, maxAttempts int) *Worker {
    return &Worker{
        store: s,
        client: &http.Client{
            Timeout: timeout,
            CheckRedirect: func(req *http.Request, via []*http.Request) error {
                return http.ErrUseLastResponse // disable automatic redirects for security
            },
        },
        maxAttempts: maxAttempts,
        now:         time.Now,
    }
}

// Process handles a single queue message.
// It returns nil if the message was processed successfully (including permanent failures),
// or an error if it should be retried at the infrastructure level (e.g., DynamoDB issue).
func (w *Worker) Process(ctx context.Context, msg domain.QueueMessage) error {
    // Acquire attempt lock
    acquired, err := w.store.AcquireDeliveryAttempt(ctx, msg.DeliveryID, msg.Attempt, 30*time.Second)
    if err != nil {
        return fmt.Errorf("acquire attempt: %w", err)
    }
    if !acquired {
        // Duplicate or stale message – ignore
        return nil
    }

    // Fetch delivery, event, endpoint
    delivery, err := w.store.GetDelivery(ctx, msg.DeliveryID)
    if err != nil {
        return fmt.Errorf("get delivery: %w", err)
    }
    event, err := w.store.GetEvent(ctx, msg.EventID)
    if err != nil {
        return fmt.Errorf("get event: %w", err)
    }
    endpoint, err := w.store.GetEndpoint(ctx, msg.EndpointID)
    if err != nil {
        return fmt.Errorf("get endpoint: %w", err)
    }
    if !endpoint.Enabled {
        // Endpoint disabled – record as permanent failure
        return w.recordFailure(ctx, delivery, msg, 0, "endpoint disabled", 0, "", false)
    }

    // Build webhook envelope
    envelope := domain.WebhookEnvelope{
        ID:        event.EventID,
        Type:      event.Type,
        CreatedAt: event.CreatedAt,
        Data:      json.RawMessage(event.PayloadJSON),
    }
    body, err := json.Marshal(envelope)
    if err != nil {
        return w.recordFailure(ctx, delivery, msg, 0, "marshal error: "+err.Error(), 0, "", false)
    }

    started := w.now()
    timestamp := started.Unix()
    req, err := http.NewRequestWithContext(ctx, "POST", endpoint.URL, bytes.NewReader(body))
    if err != nil {
        return w.recordFailure(ctx, delivery, msg, 0, err.Error(), 0, "", true)
    }
    req.Header.Set("Content-Type", "application/json")
    req.Header.Set("User-Agent", "WebhookReliabilityPlatform/1.0")
    req.Header.Set("X-Webhook-ID", msg.DeliveryID)
    req.Header.Set("X-Webhook-Event-ID", msg.EventID)
    req.Header.Set("X-Webhook-Timestamp", strconv.FormatInt(timestamp, 10))
    req.Header.Set("X-Webhook-Signature", Sign(endpoint.Secret, timestamp, body))

    resp, err := w.client.Do(req)
    duration := time.Since(started)
    if err != nil {
        // Network or timeout error – retry
        return w.recordFailure(ctx, delivery, msg, 0, err.Error(), duration, "", true)
    }
    defer resp.Body.Close()

    // Read limited response
    respBody, _ := io.ReadAll(io.LimitReader(resp.Body, 1024))
    preview := string(respBody)
    if resp.StatusCode >= 200 && resp.StatusCode < 300 {
        return w.recordSuccess(ctx, delivery, msg, resp.StatusCode, duration, preview)
    }

    retryable := IsRetryableStatus(resp.StatusCode)
    return w.recordFailure(ctx, delivery, msg, resp.StatusCode, fmt.Sprintf("HTTP %d", resp.StatusCode), duration, preview, retryable)
}

func (w *Worker) recordSuccess(ctx context.Context, delivery domain.Delivery, msg domain.QueueMessage, status int, dur time.Duration, preview string) error {
    now := w.now()
    delivery.Status = domain.DeliverySucceeded
    delivery.AttemptCount = msg.Attempt
    delivery.LastStatusCode = status
    delivery.LastError = ""
    delivery.UpdatedAt = domain.NowString(now)

    attempt := domain.DeliveryAttempt{
        PK:              "DELIVERY#" + delivery.DeliveryID,
        SK:              fmt.Sprintf("ATTEMPT#%06d", msg.Attempt),
        EntityType:      "DELIVERY_ATTEMPT",
        DeliveryID:      delivery.DeliveryID,
        Attempt:         msg.Attempt,
        StatusCode:      status,
        DurationMS:      dur.Milliseconds(),
        ResponsePreview: preview,
        CreatedAt:       domain.NowString(now),
    }
    return w.store.SaveSuccessfulAttempt(ctx, delivery, attempt)
}

func (w *Worker) recordFailure(ctx context.Context, delivery domain.Delivery, msg domain.QueueMessage, status int, errMsg string, dur time.Duration, preview string, retryable bool) error {
    now := w.now()
    delivery.AttemptCount = msg.Attempt
    delivery.LastStatusCode = status
    delivery.LastError = errMsg
    delivery.UpdatedAt = domain.NowString(now)

    attempt := domain.DeliveryAttempt{
        PK:              "DELIVERY#" + delivery.DeliveryID,
        SK:              fmt.Sprintf("ATTEMPT#%06d", msg.Attempt),
        EntityType:      "DELIVERY_ATTEMPT",
        DeliveryID:      delivery.DeliveryID,
        Attempt:         msg.Attempt,
        StatusCode:      status,
        Error:           errMsg,
        DurationMS:      dur.Milliseconds(),
        ResponsePreview: preview,
        CreatedAt:       domain.NowString(now),
    }

    if !retryable {
        delivery.Status = domain.DeliveryFailed
        return w.store.SaveFailedAttemptWithRetry(ctx, delivery, attempt, nil)
    }

    if msg.Attempt >= w.maxAttempts {
        delivery.Status = domain.DeliveryExhausted
        return w.store.SaveFailedAttemptWithRetry(ctx, delivery, attempt, nil)
    }

    delivery.Status = domain.DeliveryRetrying
    nextMsg := msg
    nextMsg.Attempt++
    msgJSON, _ := json.Marshal(nextMsg)
    outboxID, _ := ids.New("out")
    delay := RetryDelay(nextMsg.Attempt)
    outbox := domain.OutboxItem{
        PK:           "OUTBOX#" + outboxID,
        SK:           "MESSAGE",
        EntityType:   "OUTBOX",
        OutboxID:     outboxID,
        DeliveryID:   delivery.DeliveryID,
        MessageJSON:  string(msgJSON),
        DelaySeconds: int32(delay.Seconds()),
        Status:       "PENDING",
        CreatedAt:    domain.NowString(now),
        UpdatedAt:    domain.NowString(now),
    }
    return w.store.SaveFailedAttemptWithRetry(ctx, delivery, attempt, &outbox)
}