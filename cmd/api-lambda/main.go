package main

import (
    "context"
    "encoding/json"
    "log"
    "net/http"
    "strings"
    "time"
    "github.com/aws/aws-lambda-go/events"
    "github.com/aws/aws-lambda-go/lambda"
    "github.com/aws/aws-sdk-go-v2/config"
    "github.com/aws/aws-sdk-go-v2/service/dynamodb"
    "github.com/ducmanhto/webhook-reliability-platform/internal/auth"
    "github.com/ducmanhto/webhook-reliability-platform/internal/config"
    "github.com/ducmanhto/webhook-reliability-platform/internal/delivery"
    "github.com/ducmanhto/webhook-reliability-platform/internal/publisher"
    "github.com/ducmanhto/webhook-reliability-platform/internal/service"
    "github.com/ducmanhto/webhook-reliability-platform/internal/store"
)

type APILambda struct {
    authSvc     *auth.Authenticator
    webhookSvc  *service.WebhookService
    eventSvc    *service.EventService
    deliverySvc *service.DeliveryService
    store       store.Store
}

func (api *APILambda) Handle(ctx context.Context, req events.APIGatewayV2HTTPRequest) (events.APIGatewayV2HTTPResponse, error) {
    method := req.RequestContext.HTTP.Method
    path := req.RequestContext.HTTP.Path

    switch {
    case method == "POST" && path == "/webhooks":
        return api.createWebhook(ctx, req)
    case method == "GET" && path == "/webhooks":
        return api.listWebhooks(ctx, req)
    case method == "POST" && path == "/events":
        return api.createEvent(ctx, req)
    case method == "GET" && strings.HasPrefix(path, "/events/") && strings.HasSuffix(path, "/deliveries"):
        eventID := strings.TrimSuffix(strings.TrimPrefix(path, "/events/"), "/deliveries")
        return api.listDeliveries(ctx, req, eventID)
    case method == "GET" && strings.HasPrefix(path, "/deliveries/"):
        deliveryID := strings.TrimPrefix(path, "/deliveries/")
        return api.getDelivery(ctx, req, deliveryID)
    case method == "POST" && strings.HasPrefix(path, "/deliveries/") && strings.HasSuffix(path, "/replay"):
        deliveryID := strings.TrimSuffix(strings.TrimPrefix(path, "/deliveries/"), "/replay")
        return api.replayDelivery(ctx, req, deliveryID)
    default:
        return jsonResponse(http.StatusNotFound, map[string]string{"error": "not found"})
    }
}

func (api *APILambda) createWebhook(ctx context.Context, req events.APIGatewayV2HTTPRequest) (events.APIGatewayV2HTTPResponse, error) {
    ctx, err := api.authSvc.Authenticate(ctx, req.Headers["x-api-key"])
    if err != nil {
        return jsonResponse(http.StatusUnauthorized, map[string]string{"error": "unauthorized"})
    }
    customerID, _ := auth.CustomerID(ctx)

    var input service.CreateEndpointInput
    if err := json.Unmarshal([]byte(req.Body), &input); err != nil {
        return jsonResponse(http.StatusBadRequest, map[string]string{"error": "invalid JSON"})
    }

    ep, err := api.webhookSvc.CreateEndpoint(ctx, customerID, input)
    if err != nil {
        return jsonResponse(http.StatusBadRequest, map[string]string{"error": err.Error()})
    }
    return jsonResponse(http.StatusCreated, map[string]interface{}{
        "endpointId": ep.EndpointID,
        "secret":     ep.Secret,
        "enabled":    ep.Enabled,
    })
}

func (api *APILambda) listWebhooks(ctx context.Context, req events.APIGatewayV2HTTPRequest) (events.APIGatewayV2HTTPResponse, error) {
    ctx, err := api.authSvc.Authenticate(ctx, req.Headers["x-api-key"])
    if err != nil {
        return jsonResponse(http.StatusUnauthorized, map[string]string{"error": "unauthorized"})
    }
    customerID, _ := auth.CustomerID(ctx)
    endpoints, err := api.webhookSvc.ListEndpoints(ctx, customerID)
    if err != nil {
        return jsonResponse(http.StatusInternalServerError, map[string]string{"error": err.Error()})
    }
    return jsonResponse(http.StatusOK, endpoints)
}

func (api *APILambda) createEvent(ctx context.Context, req events.APIGatewayV2HTTPRequest) (events.APIGatewayV2HTTPResponse, error) {
    ctx, err := api.authSvc.Authenticate(ctx, req.Headers["x-api-key"])
    if err != nil {
        return jsonResponse(http.StatusUnauthorized, map[string]string{"error": "unauthorized"})
    }
    customerID, _ := auth.CustomerID(ctx)

    idempotencyKey := req.Headers["idempotency-key"]
    if idempotencyKey == "" {
        return jsonResponse(http.StatusBadRequest, map[string]string{"error": "Idempotency-Key required"})
    }

    var input service.CreateEventInput
    if err := json.Unmarshal([]byte(req.Body), &input); err != nil {
        return jsonResponse(http.StatusBadRequest, map[string]string{"error": "invalid JSON"})
    }

    result, err := api.eventSvc.CreateEvent(ctx, customerID, idempotencyKey, input)
    if err != nil {
        return jsonResponse(http.StatusInternalServerError, map[string]string{"error": err.Error()})
    }
    // In AWS mode, outbox + dispatcher handle publishing, so we don't need to publish here.
    return jsonResponse(http.StatusAccepted, map[string]interface{}{
        "eventId":       result.EventID,
        "status":        "QUEUED",
        "deliveryCount": result.DeliveryCount,
    })
}

func (api *APILambda) listDeliveries(ctx context.Context, req events.APIGatewayV2HTTPRequest, eventID string) (events.APIGatewayV2HTTPResponse, error) {
    ctx, err := api.authSvc.Authenticate(ctx, req.Headers["x-api-key"])
    if err != nil {
        return jsonResponse(http.StatusUnauthorized, map[string]string{"error": "unauthorized"})
    }
    customerID, _ := auth.CustomerID(ctx)

    deliveries, err := api.deliverySvc.ListDeliveriesForEvent(ctx, customerID, eventID)
    if err != nil {
        if err == store.ErrNotFound {
            return jsonResponse(http.StatusNotFound, map[string]string{"error": "event not found"})
        }
        return jsonResponse(http.StatusInternalServerError, map[string]string{"error": err.Error()})
    }
    return jsonResponse(http.StatusOK, map[string]interface{}{
        "eventId": eventID,
        "deliveries": deliveries,
    })
}

func (api *APILambda) getDelivery(ctx context.Context, req events.APIGatewayV2HTTPRequest, deliveryID string) (events.APIGatewayV2HTTPResponse, error) {
    ctx, err := api.authSvc.Authenticate(ctx, req.Headers["x-api-key"])
    if err != nil {
        return jsonResponse(http.StatusUnauthorized, map[string]string{"error": "unauthorized"})
    }
    customerID, _ := auth.CustomerID(ctx)

    d, attempts, err := api.deliverySvc.GetDeliveryWithAttempts(ctx, customerID, deliveryID)
    if err != nil {
        if err == store.ErrNotFound {
            return jsonResponse(http.StatusNotFound, map[string]string{"error": "delivery not found"})
        }
        return jsonResponse(http.StatusInternalServerError, map[string]string{"error": err.Error()})
    }
    return jsonResponse(http.StatusOK, map[string]interface{}{
        "deliveryId":   d.DeliveryID,
        "eventId":      d.EventID,
        "endpointId":   d.EndpointID,
        "status":       d.Status,
        "attemptCount": d.AttemptCount,
        "replayCount":  d.ReplayCount,
        "attempts":     attempts,
    })
}

func (api *APILambda) replayDelivery(ctx context.Context, req events.APIGatewayV2HTTPRequest, deliveryID string) (events.APIGatewayV2HTTPResponse, error) {
    ctx, err := api.authSvc.Authenticate(ctx, req.Headers["x-api-key"])
    if err != nil {
        return jsonResponse(http.StatusUnauthorized, map[string]string{"error": "unauthorized"})
    }
    customerID, _ := auth.CustomerID(ctx)

    updated, err := api.deliverySvc.ReplayDelivery(ctx, customerID, deliveryID)
    if err != nil {
        if err == store.ErrNotFound {
            return jsonResponse(http.StatusNotFound, map[string]string{"error": "delivery not found"})
        }
        return jsonResponse(http.StatusInternalServerError, map[string]string{"error": err.Error()})
    }
    return jsonResponse(http.StatusAccepted, map[string]interface{}{
        "deliveryId":  updated.DeliveryID,
        "status":      updated.Status,
        "nextAttempt": updated.AttemptCount + 1,
        "replayCount": updated.ReplayCount,
    })
}

func jsonResponse(status int, body interface{}) (events.APIGatewayV2HTTPResponse, error) {
    b, _ := json.Marshal(body)
    return events.APIGatewayV2HTTPResponse{
        StatusCode: status,
        Headers:    map[string]string{"Content-Type": "application/json"},
        Body:       string(b),
    }, nil
}

func main() {
    cfg, _ := config.Load()
    awsCfg, _ := config.LoadDefaultConfig(context.Background())
    dynamoClient := dynamodb.NewFromConfig(awsCfg)
    dynamoStore := store.NewDynamoStoreWithClient(dynamoClient, cfg.TableName) // we need a constructor that takes client
    authSvc := auth.NewAuthenticator(dynamoStore)
    webhookSvc := service.NewWebhookService(dynamoStore, cfg.AllowPrivateEndpoints)
    eventSvc := service.NewEventService(dynamoStore)
    deliverySvc := service.NewDeliveryService(dynamoStore)

    api := &APILambda{
        authSvc:     authSvc,
        webhookSvc:  webhookSvc,
        eventSvc:    eventSvc,
        deliverySvc: deliverySvc,
        store:       dynamoStore,
    }
    lambda.Start(api.Handle)
}