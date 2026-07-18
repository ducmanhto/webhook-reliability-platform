package main

import (
	"context"
	"encoding/json"
	"net/http"
	"strings"
	"testing"

	awsevents "github.com/aws/aws-lambda-go/events"

	"github.com/ducmanhto/webhook-reliability-platform/internal/auth"
	"github.com/ducmanhto/webhook-reliability-platform/internal/domain"
	"github.com/ducmanhto/webhook-reliability-platform/internal/service"
	"github.com/ducmanhto/webhook-reliability-platform/internal/testutil"
)

func TestAPILambdaRejectsUnknownRoute(t *testing.T) {
	api, _ := newTestAPI()
	resp, err := api.Handle(context.Background(), apiRequest(http.MethodGet, "/missing", "", nil))
	if err != nil {
		t.Fatalf("Handle returned error: %v", err)
	}
	if resp.StatusCode != http.StatusNotFound {
		t.Fatalf("status = %d, want 404; body=%s", resp.StatusCode, resp.Body)
	}
}

func TestAPILambdaRequiresAuthentication(t *testing.T) {
	api, _ := newTestAPI()
	resp, err := api.Handle(context.Background(), apiRequest(http.MethodGet, "/webhooks", "", nil))
	if err != nil {
		t.Fatalf("Handle returned error: %v", err)
	}
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("status = %d, want 401; body=%s", resp.StatusCode, resp.Body)
	}
}

func TestAPILambdaCreateWebhookAndListWebhooks(t *testing.T) {
	api, _ := newTestAPI()
	headers := map[string]string{"x-api-key": "test_api_key"}
	resp, err := api.Handle(context.Background(), apiRequest(http.MethodPost, "/webhooks", `{"url":"http://127.0.0.1:9999/success","eventTypes":["order.created"]}`, headers))
	if err != nil {
		t.Fatalf("Handle returned error: %v", err)
	}
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("create status = %d, want 201; body=%s", resp.StatusCode, resp.Body)
	}

	resp, err = api.Handle(context.Background(), apiRequest(http.MethodGet, "/webhooks", "", headers))
	if err != nil {
		t.Fatalf("Handle returned error: %v", err)
	}
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("list status = %d, want 200; body=%s", resp.StatusCode, resp.Body)
	}
}

func TestAPILambdaCreateEventRequiresIdempotencyKey(t *testing.T) {
	api, _ := newTestAPI()
	headers := map[string]string{"x-api-key": "test_api_key"}
	resp, err := api.Handle(context.Background(), apiRequest(http.MethodPost, "/events", `{"type":"order.created","payload":{"orderId":"ord_123"}}`, headers))
	if err != nil {
		t.Fatalf("Handle returned error: %v", err)
	}
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("status = %d, want 400; body=%s", resp.StatusCode, resp.Body)
	}
}

func TestAPILambdaCreateEventAndFetchDelivery(t *testing.T) {
	api, fs := newTestAPI()
	fs.PutEndpoint(domain.Endpoint{EndpointID: "ep_test", CustomerID: "cust_test", URL: "http://127.0.0.1:9999/success", Secret: "whsec_test", EventTypes: []string{"order.created"}, Enabled: true})

	headers := map[string]string{"x-api-key": "test_api_key", "idempotency-key": "idem-1"}
	resp, err := api.Handle(context.Background(), apiRequest(http.MethodPost, "/events", `{"type":"order.created","payload":{"orderId":"ord_123"}}`, headers))
	if err != nil {
		t.Fatalf("Handle returned error: %v", err)
	}
	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("create event status = %d, want 202; body=%s", resp.StatusCode, resp.Body)
	}
	var eventResp struct {
		EventID       string `json:"eventId"`
		DeliveryCount int    `json:"deliveryCount"`
	}
	if err := json.Unmarshal([]byte(resp.Body), &eventResp); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	if eventResp.EventID == "" || eventResp.DeliveryCount != 1 {
		t.Fatalf("unexpected event response: %+v body=%s", eventResp, resp.Body)
	}

	resp, err = api.Handle(context.Background(), apiRequest(http.MethodGet, "/events/"+eventResp.EventID+"/deliveries", "", map[string]string{"x-api-key": "test_api_key"}))
	if err != nil {
		t.Fatalf("Handle returned error: %v", err)
	}
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("list deliveries status = %d, want 200; body=%s", resp.StatusCode, resp.Body)
	}
}

func newTestAPI() (*APILambda, *testutil.FakeStore) {
	fs := testutil.NewFakeStore()
	fs.PutAPIKey(auth.HashAPIKey("test_api_key"), domain.APIKeyRecord{CustomerID: "cust_test", Enabled: true})
	return &APILambda{
		authSvc:     auth.NewAuthenticator(fs),
		webhookSvc:  service.NewWebhookService(fs, true),
		eventSvc:    service.NewEventService(fs),
		deliverySvc: service.NewDeliveryService(fs),
		store:       fs,
	}, fs
}

func apiRequest(method, path, body string, headers map[string]string) awsevents.APIGatewayV2HTTPRequest {
	if headers == nil {
		headers = map[string]string{}
	}

	routeKey := method + " " + path
	pathParams := map[string]string{}

	switch {
	case method == http.MethodGet && strings.HasPrefix(path, "/events/") && strings.HasSuffix(path, "/deliveries"):
		routeKey = "GET /events/{eventId}/deliveries"

		trimmed := strings.TrimPrefix(path, "/events/")
		eventID := strings.TrimSuffix(trimmed, "/deliveries")
		pathParams["eventId"] = eventID

	case method == http.MethodGet && strings.HasPrefix(path, "/deliveries/"):
		routeKey = "GET /deliveries/{deliveryId}"

		deliveryID := strings.TrimPrefix(path, "/deliveries/")
		pathParams["deliveryId"] = deliveryID

	case method == http.MethodPost && strings.HasPrefix(path, "/deliveries/") && strings.HasSuffix(path, "/replay"):
		routeKey = "POST /deliveries/{deliveryId}/replay"

		trimmed := strings.TrimPrefix(path, "/deliveries/")
		deliveryID := strings.TrimSuffix(trimmed, "/replay")
		pathParams["deliveryId"] = deliveryID
	}

	return awsevents.APIGatewayV2HTTPRequest{
		RouteKey:       routeKey,
		RawPath:        path,
		PathParameters: pathParams,
		RequestContext: awsevents.APIGatewayV2HTTPRequestContext{
			HTTP: awsevents.APIGatewayV2HTTPRequestContextHTTPDescription{
				Method: method,
				Path:   path,
			},
		},
		Headers: headers,
		Body:    body,
	}
}
