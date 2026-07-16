package config

import "testing"

func TestLoadDefaults(t *testing.T) {
	t.Setenv("APP_ENV", "")
	t.Setenv("AWS_REGION", "")
	t.Setenv("TABLE_NAME", "")
	t.Setenv("QUEUE_MODE", "")
	t.Setenv("QUEUE_URL", "")
	t.Setenv("DYNAMODB_ENDPOINT", "")

	cfg, err := Load()
	if err != nil {
		t.Fatalf("Load returned error: %v", err)
	}
	if cfg.Environment != "local" || cfg.AWSRegion != "us-west-2" || cfg.TableName != "WebhookPlatform" || cfg.QueueMode != "inline" {
		t.Fatalf("unexpected defaults: %+v", cfg)
	}
	if cfg.HTTPTimeoutSeconds != 8 || cfg.MaxAttempts != 5 || cfg.DeliveryRateLimit != 60 || cfg.APIRateLimit != 100 {
		t.Fatalf("unexpected numeric defaults: %+v", cfg)
	}
	if cfg.AllowPrivateEndpoints {
		t.Fatalf("AllowPrivateEndpoints default = true, want false")
	}
}

func TestLoadParsesOverrides(t *testing.T) {
	t.Setenv("APP_ENV", "aws")
	t.Setenv("AWS_REGION", "us-east-1")
	t.Setenv("TABLE_NAME", "TestTable")
	t.Setenv("QUEUE_MODE", "sqs")
	t.Setenv("QUEUE_URL", "https://sqs.example.invalid/queue")
	t.Setenv("DYNAMODB_ENDPOINT", "http://localhost:8000")
	t.Setenv("HTTP_TIMEOUT_SECONDS", "2")
	t.Setenv("MAX_ATTEMPTS", "3")
	t.Setenv("DELIVERY_RATE_LIMIT", "7")
	t.Setenv("API_RATE_LIMIT", "11")
	t.Setenv("ALLOW_PRIVATE_ENDPOINTS", "true")

	cfg, err := Load()
	if err != nil {
		t.Fatalf("Load returned error: %v", err)
	}
	if cfg.Environment != "aws" || cfg.AWSRegion != "us-east-1" || cfg.TableName != "TestTable" || cfg.QueueURL == "" {
		t.Fatalf("unexpected string config: %+v", cfg)
	}
	if cfg.HTTPTimeoutSeconds != 2 || cfg.MaxAttempts != 3 || cfg.DeliveryRateLimit != 7 || cfg.APIRateLimit != 11 {
		t.Fatalf("unexpected numeric config: %+v", cfg)
	}
	if !cfg.AllowPrivateEndpoints {
		t.Fatalf("AllowPrivateEndpoints = false, want true")
	}
}

func TestLoadRequiresQueueURLInSQSMode(t *testing.T) {
	t.Setenv("QUEUE_MODE", "sqs")
	t.Setenv("QUEUE_URL", "")
	if _, err := Load(); err == nil {
		t.Fatalf("Load returned nil error, want QUEUE_URL error")
	}
}

func TestInvalidIntegersAndBooleansFallBack(t *testing.T) {
	t.Setenv("HTTP_TIMEOUT_SECONDS", "not-an-int")
	t.Setenv("ALLOW_PRIVATE_ENDPOINTS", "not-a-bool")
	cfg, err := Load()
	if err != nil {
		t.Fatalf("Load returned error: %v", err)
	}
	if cfg.HTTPTimeoutSeconds != 8 || cfg.AllowPrivateEndpoints {
		t.Fatalf("invalid env values did not fall back: %+v", cfg)
	}
}
