package service

import (
    "context"
    "errors"
    "net/url"
    "strings"
    "time"
    "github.com/ducmanhto/webhook-reliability-platform/internal/domain"
    "github.com/ducmanhto/webhook-reliability-platform/internal/ids"
    "github.com/ducmanhto/webhook-reliability-platform/internal/store"
)

type CreateEndpointInput struct {
    URL        string   `json:"url"`
    EventTypes []string `json:"eventTypes"`
}

type WebhookService struct {
    store       store.Store
    allowPrivate bool
    now         func() time.Time
}

func NewWebhookService(s store.Store, allowPrivate bool) *WebhookService {
    return &WebhookService{
        store:       s,
        allowPrivate: allowPrivate,
        now:         time.Now,
    }
}

func (s *WebhookService) CreateEndpoint(ctx context.Context, customerID string, input CreateEndpointInput) (domain.Endpoint, error) {
    // Validate URL (scheme, host, SSRF checks)
    if err := validateEndpointURL(input.URL, s.allowPrivate); err != nil {
        return domain.Endpoint{}, err
    }

    // Normalize event types
    eventTypes := normalizeEventTypes(input.EventTypes)
    if len(eventTypes) == 0 {
        return domain.Endpoint{}, errors.New("at least one event type required")
    }

    // Limit check: list existing endpoints for customer, if >= 20 return error
    existing, _ := s.store.ListEndpoints(ctx, customerID)
    if len(existing) >= 20 {
        return domain.Endpoint{}, errors.New("maximum 20 endpoints per customer")
    }

    endpointID, _ := ids.New("ep")
    secret, _ := ids.NewSecret()
    now := domain.NowString(s.now())

    ep := domain.Endpoint{
        PK:         "CUSTOMER#" + customerID,
        SK:         "ENDPOINT#" + endpointID,
        GSI1PK:     "ENDPOINT#" + endpointID,
        GSI1SK:     "METADATA",
        EntityType: "ENDPOINT",
        EndpointID: endpointID,
        CustomerID: customerID,
        URL:        input.URL,
        Secret:     secret,
        EventTypes: eventTypes,
        Enabled:    true,
        CreatedAt:  now,
        UpdatedAt:  now,
    }

    if err := s.store.CreateEndpoint(ctx, ep); err != nil {
        return domain.Endpoint{}, err
    }
    return ep, nil
}

func normalizeEventTypes(types []string) []string {
    seen := map[string]bool{}
    result := []string{}
    for _, t := range types {
        t = strings.TrimSpace(strings.ToLower(t))
        if t != "" && !seen[t] {
            seen[t] = true
            result = append(result, t)
        }
    }
    return result
}

func validateEndpointURL(raw string, allowPrivate bool) error {
    parsed, err := url.Parse(raw)
    if err != nil || parsed.Hostname() == "" {
        return errors.New("invalid URL")
    }
    if parsed.Scheme != "http" && parsed.Scheme != "https" {
        return errors.New("only http and https schemes allowed")
    }
    if !allowPrivate {
        if parsed.Scheme != "https" {
            return errors.New("HTTPS required in production")
        }
        // Resolve host and reject private IPs
        ips, err := net.LookupIP(parsed.Hostname())
        if err != nil {
            return fmt.Errorf("resolve host: %w", err)
        }
        for _, ip := range ips {
            if ip.IsLoopback() || ip.IsPrivate() || ip.IsUnspecified() || ip.IsLinkLocalUnicast() || ip.IsLinkLocalMulticast() {
                return errors.New("private network endpoints not allowed")
            }
        }
    }
    return nil
}