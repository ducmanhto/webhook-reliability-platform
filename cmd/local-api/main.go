package main

import (
    "context"
    "encoding/json"
    "errors"
    "fmt"
    "log"
    "net/http"
    "os"
    "os/signal"
    "strconv"
    "strings"
    "time"
    "github.com/your-username/webhook-reliability-platform/internal/auth"
    "github.com/your-username/webhook-reliability-platform/internal/config"
    "github.com/your-username/webhook-reliability-platform/internal/delivery"
    "github.com/your-username/webhook-reliability-platform/internal/domain"
    "github.com/your-username/webhook-reliability-platform/internal/publisher"
    "github.com/your-username/webhook-reliability-platform/internal/service"
    "github.com/your-username/webhook-reliability-platform/internal/store"
)

func main() {
    cfg, err := config.Load()
    if err != nil {
        log.Fatal("config:", err)
    }

    ctx := context.Background()
    dynamo, err := store.NewDynamoStore(ctx, cfg.AWSRegion, cfg.TableName, cfg.DynamoDBEndpoint)
    if err != nil {
        log.Fatal("dynamo:", err)
    }

    authSvc := auth.NewAuthenticator(dynamo)
    webhookSvc := service.NewWebhookService(dynamo, cfg.AllowPrivateEndpoints)
    eventSvc := service.NewEventService(dynamo)
    deliverySvc := service.NewDeliveryService(dynamo)

    worker := delivery.NewWorker(dynamo, time.Duration(cfg.HTTPTimeoutSeconds)*time.Second, cfg.MaxAttempts)
    pub := publisher.NewInlinePublisher(worker)

    mux := http.NewServeMux()

    // Health check
    mux.HandleFunc("GET /health", func(w http.ResponseWriter, r *http.Request) {
        writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
    })

    // POST /webhooks
    mux.HandleFunc("POST /webhooks", func(w http.ResponseWriter, r *http.Request) {
        ctx, err := authSvc.Authenticate(r.Context(), r.Header.Get("X-API-Key"))
        if err != nil {
            writeError(w, http.StatusUnauthorized, "UNAUTHORIZED", "invalid API key")
            return
        }
        customerID, _ := auth.CustomerID(ctx)

        var input service.CreateEndpointInput
        if err := decodeJSON(w, r, &input); err != nil {
            writeError(w, http.StatusBadRequest, "INVALID_REQUEST", err.Error())
            return
        }

        ep, err := webhookSvc.CreateEndpoint(ctx, customerID, input)
        if err != nil {
            if strings.Contains(err.Error(), "maximum 20") {
                writeError(w, http.StatusConflict, "LIMIT_EXCEEDED", err.Error())
            } else {
                writeError(w, http.StatusBadRequest, "CREATE_FAILED", err.Error())
            }
            return
        }
        writeJSON(w, http.StatusCreated, map[string]interface{}{
            "endpointId": ep.EndpointID,
            "secret":     ep.Secret,
            "enabled":    ep.Enabled,
        })
    })

    // GET /webhooks
    mux.HandleFunc("GET /webhooks", func(w http.ResponseWriter, r *http.Request) {
        ctx, err := authSvc.Authenticate(r.Context(), r.Header.Get("X-API-Key"))
        if err != nil {
            writeError(w, http.StatusUnauthorized, "UNAUTHORIZED", "invalid API key")
            return
        }
        customerID, _ := auth.CustomerID(ctx)
        endpoints, err := webhookSvc.ListEndpoints(ctx, customerID)
        if err != nil {
            writeError(w, http.StatusInternalServerError, "LIST_FAILED", err.Error())
            return
        }
        resp := make([]map[string]interface{}, len(endpoints))
        for i, ep := range endpoints {
            resp[i] = map[string]interface{}{
                "endpointId": ep.EndpointID,
                "url":        ep.URL,
                "eventTypes": ep.EventTypes,
                "enabled":    ep.Enabled,
                "createdAt":  ep.CreatedAt,
            }
        }
        writeJSON(w, http.StatusOK, resp)
    })

    // POST /events
    mux.HandleFunc("POST /events", func(w http.ResponseWriter, r *http.Request) {
        // Rate limit check (API)
        ctx, err := authSvc.Authenticate(r.Context(), r.Header.Get("X-API-Key"))
        if err != nil {
            writeError(w, http.StatusUnauthorized, "UNAUTHORIZED", "invalid API key")
            return
        }
        customerID, _ := auth.CustomerID(ctx)

        // Rate limit
        window := time.Now().UTC().Format("2006-01-02T15:04")
        allowed, err := dynamo.IncrementRateLimit(ctx, customerID, window, cfg.APIRateLimit)
        if err != nil {
            writeError(w, http.StatusInternalServerError, "RATE_LIMIT_ERROR", err.Error())
            return
        }
        if !allowed {
            w.Header().Set("Retry-After", "60")
            writeError(w, http.StatusTooManyRequests, "RATE_LIMITED", "API rate limit exceeded")
            return
        }

        idempotencyKey := r.Header.Get("Idempotency-Key")
        if idempotencyKey == "" {
            writeError(w, http.StatusBadRequest, "MISSING_HEADER", "Idempotency-Key required")
            return
        }

        var input service.CreateEventInput
        if err := decodeJSON(w, r, &input); err != nil {
            writeError(w, http.StatusBadRequest, "INVALID_JSON", err.Error())
            return
        }

        result, err := eventSvc.CreateEvent(ctx, customerID, idempotencyKey, input)
        if err != nil {
            writeError(w, http.StatusInternalServerError, "CREATE_FAILED", err.Error())
            return
        }

        // If new event, publish deliveries (local inline)
        if result.Created {
            deliveries, err := dynamo.ListDeliveriesForEvent(ctx, result.EventID)
            if err != nil {
                log.Printf("Failed to list deliveries for publishing: %v", err)
            } else {
                for _, d := range deliveries {
                    msg := domain.QueueMessage{
                        DeliveryID: d.DeliveryID,
                        EventID:    d.EventID,
                        EndpointID: d.EndpointID,
                        CustomerID: d.CustomerID,
                        Attempt:    1,
                    }
                    pub.Publish(msg, 0)
                }
            }
        }

        writeJSON(w, http.StatusAccepted, map[string]interface{}{
            "eventId":       result.EventID,
            "status":        "QUEUED",
            "deliveryCount": result.DeliveryCount,
        })
    })

    // GET /events/{eventId}/deliveries
    mux.HandleFunc("GET /events/{eventId}/deliveries", func(w http.ResponseWriter, r *http.Request) {
        eventID := r.PathValue("eventId")
        ctx, err := authSvc.Authenticate(r.Context(), r.Header.Get("X-API-Key"))
        if err != nil {
            writeError(w, http.StatusUnauthorized, "UNAUTHORIZED", "invalid API key")
            return
        }
        customerID, _ := auth.CustomerID(ctx)

        deliveries, err := deliverySvc.ListDeliveriesForEvent(ctx, customerID, eventID)
        if err != nil {
            if errors.Is(err, store.ErrNotFound) {
                writeError(w, http.StatusNotFound, "NOT_FOUND", "event not found")
            } else {
                writeError(w, http.StatusInternalServerError, "LIST_FAILED", err.Error())
            }
            return
        }
        resp := make([]map[string]interface{}, len(deliveries))
        for i, d := range deliveries {
            resp[i] = map[string]interface{}{
                "deliveryId":     d.DeliveryID,
                "endpointId":     d.EndpointID,
                "status":         d.Status,
                "attemptCount":   d.AttemptCount,
                "lastStatusCode": d.LastStatusCode,
                "updatedAt":      d.UpdatedAt,
            }
        }
        writeJSON(w, http.StatusOK, map[string]interface{}{
            "eventId":   eventID,
            "deliveries": resp,
        })
    })

    // GET /deliveries/{deliveryId}
    mux.HandleFunc("GET /deliveries/{deliveryId}", func(w http.ResponseWriter, r *http.Request) {
        deliveryID := r.PathValue("deliveryId")
        ctx, err := authSvc.Authenticate(r.Context(), r.Header.Get("X-API-Key"))
        if err != nil {
            writeError(w, http.StatusUnauthorized, "UNAUTHORIZED", "invalid API key")
            return
        }
        customerID, _ := auth.CustomerID(ctx)

        d, attempts, err := deliverySvc.GetDeliveryWithAttempts(ctx, customerID, deliveryID)
        if err != nil {
            if errors.Is(err, store.ErrNotFound) {
                writeError(w, http.StatusNotFound, "NOT_FOUND", "delivery not found")
            } else {
                writeError(w, http.StatusInternalServerError, "GET_FAILED", err.Error())
            }
            return
        }
        writeJSON(w, http.StatusOK, map[string]interface{}{
            "deliveryId":   d.DeliveryID,
            "eventId":      d.EventID,
            "endpointId":   d.EndpointID,
            "status":       d.Status,
            "attemptCount": d.AttemptCount,
            "replayCount":  d.ReplayCount,
            "attempts":     attempts,
        })
    })

    // POST /deliveries/{deliveryId}/replay
    mux.HandleFunc("POST /deliveries/{deliveryId}/replay", func(w http.ResponseWriter, r *http.Request) {
        deliveryID := r.PathValue("deliveryId")
        ctx, err := authSvc.Authenticate(r.Context(), r.Header.Get("X-API-Key"))
        if err != nil {
            writeError(w, http.StatusUnauthorized, "UNAUTHORIZED", "invalid API key")
            return
        }
        customerID, _ := auth.CustomerID(ctx)

        updated, err := deliverySvc.ReplayDelivery(ctx, customerID, deliveryID)
        if err != nil {
            if errors.Is(err, store.ErrNotFound) {
                writeError(w, http.StatusNotFound, "NOT_FOUND", "delivery not found")
            } else {
                writeError(w, http.StatusInternalServerError, "REPLAY_FAILED", err.Error())
            }
            return
        }
        // Publish immediately (inline)
        nextAttempt := updated.AttemptCount + 1
        msg := domain.QueueMessage{
            DeliveryID: updated.DeliveryID,
            EventID:    updated.EventID,
            EndpointID: updated.EndpointID,
            CustomerID: updated.CustomerID,
            Attempt:    nextAttempt,
        }
        pub.Publish(msg, 0)

        writeJSON(w, http.StatusAccepted, map[string]interface{}{
            "deliveryId":  updated.DeliveryID,
            "status":      updated.Status,
            "nextAttempt": nextAttempt,
            "replayCount": updated.ReplayCount,
        })
    })

    server := &http.Server{
        Addr:         ":8080",
        Handler:      mux,
        ReadTimeout:  5 * time.Second,
        WriteTimeout: 10 * time.Second,
        IdleTimeout:  120 * time.Second,
    }

    log.Println("Local API starting on :8080")
    go func() {
        if err := server.ListenAndServe(); err != nil && err != http.ErrServerClosed {
            log.Fatal("server error:", err)
        }
    }()

    quit := make(chan os.Signal, 1)
    signal.Notify(quit, os.Interrupt)
    <-quit
    log.Println("shutting down...")
    ctxShutdown, cancel := context.WithTimeout(context.Background(), 5*time.Second)
    defer cancel()
    server.Shutdown(ctxShutdown)
}

// Helper functions
func writeJSON(w http.ResponseWriter, status int, data interface{}) {
    w.Header().Set("Content-Type", "application/json")
    w.WriteHeader(status)
    json.NewEncoder(w).Encode(data)
}

func writeError(w http.ResponseWriter, status int, code, msg string) {
    writeJSON(w, status, map[string]interface{}{
        "error": map[string]string{
            "code":    code,
            "message": msg,
        },
    })
}

func decodeJSON(w http.ResponseWriter, r *http.Request, target interface{}) error {
    r.Body = http.MaxBytesReader(w, r.Body, 1<<20)
    dec := json.NewDecoder(r.Body)
    dec.DisallowUnknownFields()
    if err := dec.Decode(target); err != nil {
        return err
    }
    if dec.More() {
        return errors.New("extra data after JSON object")
    }
    return nil
}