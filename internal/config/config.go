package config

import (
    "fmt"
    "os"
    "strconv"
)

type Config struct {
    Environment           string
    AWSRegion             string
    TableName             string
    QueueURL              string
    DynamoDBEndpoint      string // for local DynamoDB
    QueueMode             string // "inline" or "sqs"
    AllowPrivateEndpoints bool
    HTTPTimeoutSeconds    int
    MaxAttempts           int
    DeliveryRateLimit     int
    APIRateLimit          int
    LogLevel              string
}

func Load() (Config, error) {
    cfg := Config{
        Environment:           getEnv("APP_ENV", "local"),
        AWSRegion:             getEnv("AWS_REGION", "us-west-2"),
        TableName:             getEnv("TABLE_NAME", "WebhookPlatform"),
        QueueURL:              os.Getenv("QUEUE_URL"),
        DynamoDBEndpoint:      os.Getenv("DYNAMODB_ENDPOINT"),
        QueueMode:             getEnv("QUEUE_MODE", "inline"),
        HTTPTimeoutSeconds:    getEnvInt("HTTP_TIMEOUT_SECONDS", 8),
        MaxAttempts:           getEnvInt("MAX_ATTEMPTS", 5),
        DeliveryRateLimit:     getEnvInt("DELIVERY_RATE_LIMIT", 60),
        APIRateLimit:          getEnvInt("API_RATE_LIMIT", 100),
        LogLevel:              getEnv("LOG_LEVEL", "info"),
        AllowPrivateEndpoints: getEnvBool("ALLOW_PRIVATE_ENDPOINTS", false),
    }
    if cfg.TableName == "" {
        return Config{}, fmt.Errorf("TABLE_NAME is required")
    }
    if cfg.QueueMode == "sqs" && cfg.QueueURL == "" {
        return Config{}, fmt.Errorf("QUEUE_URL is required when QUEUE_MODE=sqs")
    }
    return cfg, nil
}

func getEnv(key, fallback string) string {
    if v := os.Getenv(key); v != "" {
        return v
    }
    return fallback
}

func getEnvInt(key string, fallback int) int {
    if v := os.Getenv(key); v != "" {
        if i, err := strconv.Atoi(v); err == nil {
            return i
        }
    }
    return fallback
}

func getEnvBool(key string, fallback bool) bool {
    if v := os.Getenv(key); v != "" {
        if b, err := strconv.ParseBool(v); err == nil {
            return b
        }
    }
    return fallback
}