package main

import (
	"bytes"
	"context"
	"encoding/csv"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

const maxResponseBody = 2 << 20 // 2 MiB

type config struct {
	APIBase           string
	APIKey            string
	EventType         string
	Requests          int
	Concurrency       int
	PollConcurrency   int
	WarmupRequests    int
	IdempotencyCopies int
	HTTPTimeout       time.Duration
	PollInterval      time.Duration
	MaxDeliveryWait   time.Duration
	OutputDir         string
}

type createEventResponse struct {
	EventID       string `json:"eventId"`
	Status        string `json:"status"`
	DeliveryCount int    `json:"deliveryCount"`
}

type rawDelivery struct {
	DeliveryIDLower   string `json:"deliveryId"`
	DeliveryIDUpper   string `json:"DeliveryID"`
	StatusLower       string `json:"status"`
	StatusUpper       string `json:"Status"`
	AttemptCountLower int    `json:"attemptCount"`
	AttemptCountUpper int    `json:"AttemptCount"`
}

type delivery struct {
	DeliveryID   string
	Status       string
	AttemptCount int
}

type deliveryListResponse struct {
	EventIDLower string        `json:"eventId"`
	EventIDUpper string        `json:"EventID"`
	Deliveries   []rawDelivery `json:"deliveries"`
}

type sample struct {
	Index                 int       `json:"index"`
	StartedAt             time.Time `json:"startedAt"`
	EventID               string    `json:"eventId,omitempty"`
	DeliveryIDs           []string  `json:"deliveryIds,omitempty"`
	ExpectedDeliveryCount int       `json:"expectedDeliveryCount"`
	HTTPStatus            int       `json:"httpStatus"`
	APILatencyMS          float64   `json:"apiLatencyMs"`
	EndToEndLatencyMS     float64   `json:"endToEndLatencyMs,omitempty"`
	ReadLatencyMS         float64   `json:"readLatencyMs,omitempty"`
	FinalStatus           string    `json:"finalStatus,omitempty"`
	Error                 string    `json:"error,omitempty"`
}

type metricSummary struct {
	Count  int     `json:"count"`
	MinMS  float64 `json:"minMs"`
	MeanMS float64 `json:"meanMs"`
	P50MS  float64 `json:"p50Ms"`
	P95MS  float64 `json:"p95Ms"`
	P99MS  float64 `json:"p99Ms"`
	MaxMS  float64 `json:"maxMs"`
}

type idempotencySummary struct {
	Copies         int         `json:"copies"`
	UniqueEventIDs []string    `json:"uniqueEventIds"`
	HTTPStatuses   map[int]int `json:"httpStatuses"`
	Passed         bool        `json:"passed"`
	Error          string      `json:"error,omitempty"`
}

type report struct {
	RunID                    string             `json:"runId"`
	GeneratedAt              time.Time          `json:"generatedAt"`
	APIBase                  string             `json:"apiBase"`
	EventType                string             `json:"eventType"`
	RequestedEvents          int                `json:"requestedEvents"`
	Concurrency              int                `json:"concurrency"`
	PollConcurrency          int                `json:"pollConcurrency"`
	CreatePhaseSeconds       float64            `json:"createPhaseSeconds"`
	EndToEndPhaseSeconds     float64            `json:"endToEndPhaseSeconds"`
	AcceptedEvents           int                `json:"acceptedEvents"`
	SuccessfulDeliveries     int                `json:"successfulDeliveries"`
	CreateThroughputPerSec   float64            `json:"createThroughputPerSecond"`
	EndToEndThroughputPerSec float64            `json:"endToEndThroughputPerSecond"`
	HTTPStatuses             map[int]int        `json:"httpStatuses"`
	FinalStatuses            map[string]int     `json:"finalStatuses"`
	APILatency               metricSummary      `json:"apiLatency"`
	EndToEndLatency          metricSummary      `json:"endToEndLatency"`
	ReadLatency              metricSummary      `json:"readLatency"`
	Idempotency              idempotencySummary `json:"idempotency"`
	Samples                  []sample           `json:"samples"`
}

func main() {
	cfg, err := loadConfig()
	if err != nil {
		fatal(err)
	}

	client := &http.Client{
		Timeout: cfg.HTTPTimeout,
		Transport: &http.Transport{
			MaxIdleConns:        cfg.Concurrency * 4,
			MaxIdleConnsPerHost: cfg.Concurrency * 4,
			MaxConnsPerHost:     cfg.Concurrency * 4,
			IdleConnTimeout:     90 * time.Second,
		},
	}

	ctx := context.Background()
	fmt.Printf("Performance target: %s\n", cfg.APIBase)
	fmt.Printf("Requests=%d concurrency=%d pollConcurrency=%d eventType=%s\n",
		cfg.Requests, cfg.Concurrency, cfg.PollConcurrency, cfg.EventType)

	if err := warmup(ctx, client, cfg); err != nil {
		fatal(fmt.Errorf("warmup failed: %w", err))
	}

	idem := runIdempotencyProbe(ctx, client, cfg)
	if idem.Passed {
		fmt.Printf("Idempotency probe: PASS (%d concurrent copies -> one event ID)\n", idem.Copies)
	} else {
		fmt.Printf("Idempotency probe: FAIL: %s\n", idem.Error)
	}

	createStart := time.Now()
	samples := runCreateLoad(ctx, client, cfg)
	createElapsed := time.Since(createStart)

	accepted := 0
	for i := range samples {
		if samples[i].HTTPStatus == http.StatusAccepted && samples[i].EventID != "" {
			accepted++
		}
	}
	fmt.Printf("Create phase: accepted=%d/%d elapsed=%s throughput=%.2f events/s\n",
		accepted, len(samples), createElapsed.Round(time.Millisecond), safeRate(accepted, createElapsed))

	e2eStart := time.Now()
	runDeliveryPolling(ctx, client, cfg, samples)
	e2eElapsed := time.Since(e2eStart)

	runReadBenchmark(ctx, client, cfg, samples)

	rep := buildReport(cfg, samples, idem, createElapsed, e2eElapsed)
	jsonPath, csvPath, err := writeReport(cfg.OutputDir, rep)
	if err != nil {
		fatal(err)
	}

	printReport(rep)
	fmt.Printf("JSON report: %s\n", jsonPath)
	fmt.Printf("CSV samples: %s\n", csvPath)

	if rep.AcceptedEvents != cfg.Requests || rep.SuccessfulDeliveries != rep.AcceptedEvents || !rep.Idempotency.Passed {
		os.Exit(1)
	}
}

func loadConfig() (config, error) {
	apiBase := strings.TrimRight(strings.TrimSpace(os.Getenv("API_BASE")), "/")
	if apiBase == "" {
		return config{}, errors.New("API_BASE is required")
	}
	apiKey := firstNonEmpty(os.Getenv("PERF_API_KEY"), os.Getenv("SEED_API_KEY"), os.Getenv("API_KEY"))
	if apiKey == "" {
		return config{}, errors.New("set PERF_API_KEY, SEED_API_KEY, or API_KEY")
	}

	requests, err := envInt("PERF_REQUESTS", 50, 1)
	if err != nil {
		return config{}, err
	}
	concurrency, err := envInt("PERF_CONCURRENCY", 5, 1)
	if err != nil {
		return config{}, err
	}
	pollConcurrency, err := envInt("PERF_POLL_CONCURRENCY", concurrency, 1)
	if err != nil {
		return config{}, err
	}
	warmups, err := envInt("PERF_WARMUP_REQUESTS", 3, 0)
	if err != nil {
		return config{}, err
	}
	idemCopies, err := envInt("PERF_IDEMPOTENCY_COPIES", 10, 0)
	if err != nil {
		return config{}, err
	}
	httpTimeout, err := envDuration("PERF_HTTP_TIMEOUT", 15*time.Second)
	if err != nil {
		return config{}, err
	}
	pollInterval, err := envDuration("PERF_POLL_INTERVAL", time.Second)
	if err != nil {
		return config{}, err
	}
	maxWait, err := envDuration("PERF_MAX_DELIVERY_WAIT", 2*time.Minute)
	if err != nil {
		return config{}, err
	}

	return config{
		APIBase:           apiBase,
		APIKey:            apiKey,
		EventType:         envString("PERF_EVENT_TYPE", "perf.success"),
		Requests:          requests,
		Concurrency:       concurrency,
		PollConcurrency:   pollConcurrency,
		WarmupRequests:    warmups,
		IdempotencyCopies: idemCopies,
		HTTPTimeout:       httpTimeout,
		PollInterval:      pollInterval,
		MaxDeliveryWait:   maxWait,
		OutputDir:         envString("PERF_OUTPUT_DIR", "performance-results"),
	}, nil
}

func warmup(ctx context.Context, client *http.Client, cfg config) error {
	for i := 0; i < cfg.WarmupRequests; i++ {
		status, _, _, err := doJSON(ctx, client, http.MethodGet, cfg.APIBase+"/webhooks", cfg.APIKey, "", nil)
		if err != nil {
			return err
		}
		if status != http.StatusOK {
			return fmt.Errorf("GET /webhooks returned %d", status)
		}
	}
	return nil
}

func runIdempotencyProbe(ctx context.Context, client *http.Client, cfg config) idempotencySummary {
	out := idempotencySummary{
		Copies:       cfg.IdempotencyCopies,
		HTTPStatuses: map[int]int{},
	}
	if cfg.IdempotencyCopies == 0 {
		out.Passed = true
		return out
	}

	key := fmt.Sprintf("perf-idempotency-%d", time.Now().UnixNano())
	body := map[string]any{
		"type": cfg.EventType,
		"payload": map[string]any{
			"probe": "idempotency",
			"run":   key,
		},
	}

	type result struct {
		status  int
		eventID string
		err     error
	}
	results := make(chan result, cfg.IdempotencyCopies)
	var wg sync.WaitGroup
	start := make(chan struct{})
	for i := 0; i < cfg.IdempotencyCopies; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			status, responseBody, _, err := doJSON(ctx, client, http.MethodPost, cfg.APIBase+"/events", cfg.APIKey, key, body)
			if err != nil {
				results <- result{err: err}
				return
			}
			var response createEventResponse
			if err := json.Unmarshal(responseBody, &response); err != nil {
				results <- result{status: status, err: fmt.Errorf("decode: %w", err)}
				return
			}
			results <- result{status: status, eventID: response.EventID}
		}()
	}
	close(start)
	wg.Wait()
	close(results)

	unique := map[string]struct{}{}
	var errs []string
	for r := range results {
		out.HTTPStatuses[r.status]++
		if r.err != nil {
			errs = append(errs, r.err.Error())
			continue
		}
		if r.status != http.StatusAccepted {
			errs = append(errs, fmt.Sprintf("unexpected HTTP %d", r.status))
		}
		if r.eventID == "" {
			errs = append(errs, "empty eventId")
		} else {
			unique[r.eventID] = struct{}{}
		}
	}
	for id := range unique {
		out.UniqueEventIDs = append(out.UniqueEventIDs, id)
	}
	sort.Strings(out.UniqueEventIDs)
	out.Passed = len(errs) == 0 && len(out.UniqueEventIDs) == 1
	if !out.Passed {
		if len(out.UniqueEventIDs) != 1 {
			errs = append(errs, fmt.Sprintf("got %d unique event IDs, want 1", len(out.UniqueEventIDs)))
		}
		out.Error = strings.Join(errs, "; ")
	}
	return out
}

func runCreateLoad(ctx context.Context, client *http.Client, cfg config) []sample {
	samples := make([]sample, cfg.Requests)
	jobs := make(chan int)
	var wg sync.WaitGroup
	startGate := make(chan struct{})
	var completed atomic.Int64

	worker := func() {
		defer wg.Done()
		<-startGate
		for index := range jobs {
			started := time.Now()
			idemKey := fmt.Sprintf("perf-%d-%06d", started.UnixNano(), index)
			body := map[string]any{
				"type": cfg.EventType,
				"payload": map[string]any{
					"performanceRun": true,
					"sequence":       index,
					"sentAt":         started.UTC().Format(time.RFC3339Nano),
				},
			}
			status, responseBody, latency, err := doJSON(ctx, client, http.MethodPost, cfg.APIBase+"/events", cfg.APIKey, idemKey, body)
			s := sample{
				Index:        index,
				StartedAt:    started,
				HTTPStatus:   status,
				APILatencyMS: milliseconds(latency),
			}
			if err != nil {
				s.Error = err.Error()
				samples[index] = s
				completed.Add(1)
				continue
			}
			var response createEventResponse
			if err := json.Unmarshal(responseBody, &response); err != nil {
				s.Error = "decode create response: " + err.Error()
			} else {
				s.EventID = response.EventID
				s.ExpectedDeliveryCount = response.DeliveryCount
				if status != http.StatusAccepted {
					s.Error = fmt.Sprintf("create returned HTTP %d: %s", status, truncate(string(responseBody), 400))
				} else if response.EventID == "" {
					s.Error = "create response had empty eventId"
				} else if response.DeliveryCount < 1 {
					s.Error = "event matched no webhook endpoint; register exactly one perf endpoint"
				}
			}
			samples[index] = s
			completed.Add(1)
		}
	}

	workers := min(cfg.Concurrency, cfg.Requests)
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go worker()
	}
	go func() {
		for i := 0; i < cfg.Requests; i++ {
			jobs <- i
		}
		close(jobs)
	}()
	close(startGate)
	wg.Wait()
	_ = completed
	return samples
}

func runDeliveryPolling(ctx context.Context, client *http.Client, cfg config, samples []sample) {
	jobs := make(chan int)
	var wg sync.WaitGroup

	worker := func() {
		defer wg.Done()
		for index := range jobs {
			s := &samples[index]
			if s.HTTPStatus != http.StatusAccepted || s.EventID == "" || s.ExpectedDeliveryCount < 1 {
				continue
			}
			deliveries, finalStatus, elapsed, err := waitForDeliveries(ctx, client, cfg, *s)
			s.EndToEndLatencyMS = milliseconds(elapsed)
			s.FinalStatus = finalStatus
			for _, d := range deliveries {
				s.DeliveryIDs = append(s.DeliveryIDs, d.DeliveryID)
			}
			if err != nil {
				if s.Error == "" {
					s.Error = err.Error()
				} else {
					s.Error += "; " + err.Error()
				}
			}
		}
	}

	workers := min(cfg.PollConcurrency, len(samples))
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go worker()
	}
	for i := range samples {
		jobs <- i
	}
	close(jobs)
	wg.Wait()
}

func waitForDeliveries(ctx context.Context, client *http.Client, cfg config, s sample) ([]delivery, string, time.Duration, error) {
	deadline := time.Now().Add(cfg.MaxDeliveryWait)
	var last []delivery
	var lastErr string

	for time.Now().Before(deadline) {
		status, body, _, err := doJSON(ctx, client, http.MethodGet,
			cfg.APIBase+"/events/"+s.EventID+"/deliveries", cfg.APIKey, "", nil)
		if err != nil {
			lastErr = err.Error()
			time.Sleep(cfg.PollInterval)
			continue
		}
		if status != http.StatusOK {
			lastErr = fmt.Sprintf("poll returned HTTP %d: %s", status, truncate(string(body), 300))
			time.Sleep(cfg.PollInterval)
			continue
		}

		var response deliveryListResponse
		if err := json.Unmarshal(body, &response); err != nil {
			lastErr = "decode delivery list: " + err.Error()
			time.Sleep(cfg.PollInterval)
			continue
		}
		last = normalizeDeliveries(response.Deliveries)
		if len(last) < s.ExpectedDeliveryCount {
			time.Sleep(cfg.PollInterval)
			continue
		}

		allSucceeded := true
		allTerminal := true
		statuses := make([]string, 0, len(last))
		for _, d := range last {
			statuses = append(statuses, d.Status)
			if d.Status != "SUCCEEDED" {
				allSucceeded = false
			}
			if !isTerminal(d.Status) {
				allTerminal = false
			}
		}
		if allSucceeded {
			return last, "SUCCEEDED", time.Since(s.StartedAt), nil
		}
		if allTerminal {
			sort.Strings(statuses)
			final := strings.Join(statuses, ",")
			return last, final, time.Since(s.StartedAt), fmt.Errorf("delivery reached terminal non-success status: %s", final)
		}
		time.Sleep(cfg.PollInterval)
	}

	if lastErr != "" {
		return last, "TIMEOUT", time.Since(s.StartedAt), fmt.Errorf("timed out waiting for delivery: %s", lastErr)
	}
	return last, "TIMEOUT", time.Since(s.StartedAt), errors.New("timed out waiting for delivery")
}

func runReadBenchmark(ctx context.Context, client *http.Client, cfg config, samples []sample) {
	jobs := make(chan int)
	var wg sync.WaitGroup
	worker := func() {
		defer wg.Done()
		for index := range jobs {
			s := &samples[index]
			if s.FinalStatus != "SUCCEEDED" || len(s.DeliveryIDs) == 0 {
				continue
			}
			status, body, latency, err := doJSON(ctx, client, http.MethodGet,
				cfg.APIBase+"/deliveries/"+s.DeliveryIDs[0], cfg.APIKey, "", nil)
			s.ReadLatencyMS = milliseconds(latency)
			if err != nil {
				s.Error = appendError(s.Error, "read delivery: "+err.Error())
				continue
			}
			if status != http.StatusOK {
				s.Error = appendError(s.Error, fmt.Sprintf("read delivery returned HTTP %d: %s", status, truncate(string(body), 300)))
			}
		}
	}
	workers := min(cfg.Concurrency, len(samples))
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go worker()
	}
	for i := range samples {
		jobs <- i
	}
	close(jobs)
	wg.Wait()
}

func doJSON(ctx context.Context, client *http.Client, method, url, apiKey, idempotencyKey string, requestBody any) (int, []byte, time.Duration, error) {
	var body io.Reader
	if requestBody != nil {
		encoded, err := json.Marshal(requestBody)
		if err != nil {
			return 0, nil, 0, err
		}
		body = bytes.NewReader(encoded)
	}

	req, err := http.NewRequestWithContext(ctx, method, url, body)
	if err != nil {
		return 0, nil, 0, err
	}
	req.Header.Set("X-API-Key", apiKey)
	if requestBody != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if idempotencyKey != "" {
		req.Header.Set("Idempotency-Key", idempotencyKey)
	}

	started := time.Now()
	resp, err := client.Do(req)
	latency := time.Since(started)
	if err != nil {
		return 0, nil, latency, err
	}
	defer resp.Body.Close()

	responseBody, readErr := io.ReadAll(io.LimitReader(resp.Body, maxResponseBody))
	if readErr != nil {
		return resp.StatusCode, responseBody, latency, readErr
	}
	return resp.StatusCode, responseBody, latency, nil
}

func normalizeDeliveries(raw []rawDelivery) []delivery {
	out := make([]delivery, 0, len(raw))
	for _, r := range raw {
		id := firstNonEmpty(r.DeliveryIDLower, r.DeliveryIDUpper)
		status := strings.ToUpper(firstNonEmpty(r.StatusLower, r.StatusUpper))
		attemptCount := r.AttemptCountLower
		if attemptCount == 0 {
			attemptCount = r.AttemptCountUpper
		}
		out = append(out, delivery{DeliveryID: id, Status: status, AttemptCount: attemptCount})
	}
	return out
}

func isTerminal(status string) bool {
	switch strings.ToUpper(status) {
	case "SUCCEEDED", "FAILED", "EXHAUSTED":
		return true
	default:
		return false
	}
}

func buildReport(cfg config, samples []sample, idem idempotencySummary, createElapsed, e2eElapsed time.Duration) report {
	statusCounts := map[int]int{}
	finalCounts := map[string]int{}
	var apiLatencies, e2eLatencies, readLatencies []float64
	accepted := 0
	succeeded := 0

	for _, s := range samples {
		statusCounts[s.HTTPStatus]++
		if s.FinalStatus != "" {
			finalCounts[s.FinalStatus]++
		}
		if s.APILatencyMS > 0 {
			apiLatencies = append(apiLatencies, s.APILatencyMS)
		}
		if s.HTTPStatus == http.StatusAccepted && s.EventID != "" {
			accepted++
		}
		if s.FinalStatus == "SUCCEEDED" {
			succeeded++
			if s.EndToEndLatencyMS > 0 {
				e2eLatencies = append(e2eLatencies, s.EndToEndLatencyMS)
			}
		}
		if s.ReadLatencyMS > 0 {
			readLatencies = append(readLatencies, s.ReadLatencyMS)
		}
	}

	return report{
		RunID:                    strconv.FormatInt(time.Now().UnixNano(), 36),
		GeneratedAt:              time.Now().UTC(),
		APIBase:                  cfg.APIBase,
		EventType:                cfg.EventType,
		RequestedEvents:          cfg.Requests,
		Concurrency:              cfg.Concurrency,
		PollConcurrency:          cfg.PollConcurrency,
		CreatePhaseSeconds:       createElapsed.Seconds(),
		EndToEndPhaseSeconds:     e2eElapsed.Seconds(),
		AcceptedEvents:           accepted,
		SuccessfulDeliveries:     succeeded,
		CreateThroughputPerSec:   safeRate(accepted, createElapsed),
		EndToEndThroughputPerSec: safeRate(succeeded, e2eElapsed),
		HTTPStatuses:             statusCounts,
		FinalStatuses:            finalCounts,
		APILatency:               summarize(apiLatencies),
		EndToEndLatency:          summarize(e2eLatencies),
		ReadLatency:              summarize(readLatencies),
		Idempotency:              idem,
		Samples:                  samples,
	}
}

func writeReport(outputDir string, rep report) (string, string, error) {
	if err := os.MkdirAll(outputDir, 0o755); err != nil {
		return "", "", err
	}
	stamp := time.Now().UTC().Format("20060102T150405Z")
	jsonPath := filepath.Join(outputDir, "performance-"+stamp+".json")
	csvPath := filepath.Join(outputDir, "performance-"+stamp+".csv")

	jsonBytes, err := json.MarshalIndent(rep, "", "  ")
	if err != nil {
		return "", "", err
	}
	if err := os.WriteFile(jsonPath, jsonBytes, 0o644); err != nil {
		return "", "", err
	}

	file, err := os.Create(csvPath)
	if err != nil {
		return "", "", err
	}
	defer file.Close()
	writer := csv.NewWriter(file)
	defer writer.Flush()

	header := []string{"index", "event_id", "delivery_ids", "expected_delivery_count", "http_status", "api_latency_ms", "end_to_end_latency_ms", "read_latency_ms", "final_status", "error"}
	if err := writer.Write(header); err != nil {
		return "", "", err
	}
	for _, s := range rep.Samples {
		row := []string{
			strconv.Itoa(s.Index),
			s.EventID,
			strings.Join(s.DeliveryIDs, "|"),
			strconv.Itoa(s.ExpectedDeliveryCount),
			strconv.Itoa(s.HTTPStatus),
			fmt.Sprintf("%.3f", s.APILatencyMS),
			fmt.Sprintf("%.3f", s.EndToEndLatencyMS),
			fmt.Sprintf("%.3f", s.ReadLatencyMS),
			s.FinalStatus,
			s.Error,
		}
		if err := writer.Write(row); err != nil {
			return "", "", err
		}
	}
	writer.Flush()
	return jsonPath, csvPath, writer.Error()
}

func printReport(rep report) {
	fmt.Println("\n=== Performance summary ===")
	fmt.Printf("Accepted events:       %d/%d\n", rep.AcceptedEvents, rep.RequestedEvents)
	fmt.Printf("Successful deliveries: %d/%d\n", rep.SuccessfulDeliveries, rep.AcceptedEvents)
	fmt.Printf("Create throughput:     %.2f events/s\n", rep.CreateThroughputPerSec)
	fmt.Printf("E2E throughput:        %.2f events/s\n", rep.EndToEndThroughputPerSec)
	printMetric("API latency", rep.APILatency)
	printMetric("E2E latency", rep.EndToEndLatency)
	printMetric("Read latency", rep.ReadLatency)
	fmt.Printf("HTTP statuses:         %v\n", rep.HTTPStatuses)
	fmt.Printf("Final statuses:        %v\n", rep.FinalStatuses)
	fmt.Printf("Idempotency passed:    %v\n", rep.Idempotency.Passed)
}

func printMetric(name string, m metricSummary) {
	fmt.Printf("%-20s count=%d mean=%.2fms p50=%.2fms p95=%.2fms p99=%.2fms max=%.2fms\n",
		name+":", m.Count, m.MeanMS, m.P50MS, m.P95MS, m.P99MS, m.MaxMS)
}

func summarize(values []float64) metricSummary {
	if len(values) == 0 {
		return metricSummary{}
	}
	copyValues := append([]float64(nil), values...)
	sort.Float64s(copyValues)
	var sum float64
	for _, value := range copyValues {
		sum += value
	}
	return metricSummary{
		Count:  len(copyValues),
		MinMS:  copyValues[0],
		MeanMS: sum / float64(len(copyValues)),
		P50MS:  percentile(copyValues, 0.50),
		P95MS:  percentile(copyValues, 0.95),
		P99MS:  percentile(copyValues, 0.99),
		MaxMS:  copyValues[len(copyValues)-1],
	}
}

func percentile(sorted []float64, p float64) float64 {
	if len(sorted) == 0 {
		return 0
	}
	if len(sorted) == 1 {
		return sorted[0]
	}
	position := p * float64(len(sorted)-1)
	lower := int(math.Floor(position))
	upper := int(math.Ceil(position))
	if lower == upper {
		return sorted[lower]
	}
	weight := position - float64(lower)
	return sorted[lower]*(1-weight) + sorted[upper]*weight
}

func envInt(name string, defaultValue, minValue int) (int, error) {
	raw := strings.TrimSpace(os.Getenv(name))
	if raw == "" {
		return defaultValue, nil
	}
	value, err := strconv.Atoi(raw)
	if err != nil || value < minValue {
		return 0, fmt.Errorf("%s must be an integer >= %d", name, minValue)
	}
	return value, nil
}

func envDuration(name string, defaultValue time.Duration) (time.Duration, error) {
	raw := strings.TrimSpace(os.Getenv(name))
	if raw == "" {
		return defaultValue, nil
	}
	value, err := time.ParseDuration(raw)
	if err != nil || value <= 0 {
		return 0, fmt.Errorf("%s must be a positive Go duration such as 5s or 2m", name)
	}
	return value, nil
}

func envString(name, defaultValue string) string {
	if value := strings.TrimSpace(os.Getenv(name)); value != "" {
		return value
	}
	return defaultValue
}

func firstNonEmpty(values ...string) string {
	for _, value := range values {
		if strings.TrimSpace(value) != "" {
			return strings.TrimSpace(value)
		}
	}
	return ""
}

func milliseconds(duration time.Duration) float64 {
	return float64(duration.Microseconds()) / 1000
}

func safeRate(count int, elapsed time.Duration) float64 {
	if elapsed <= 0 {
		return 0
	}
	return float64(count) / elapsed.Seconds()
}

func appendError(existing, next string) string {
	if existing == "" {
		return next
	}
	return existing + "; " + next
}

func truncate(value string, max int) string {
	if len(value) <= max {
		return value
	}
	return value[:max] + "..."
}

func min(a, b int) int {
	if a < b {
		return a
	}
	return b
}

func fatal(err error) {
	fmt.Fprintln(os.Stderr, "error:", err)
	os.Exit(1)
}
