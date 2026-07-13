package main

import (
    "context"
    "log"
    "time"
    "github.com/ducmanhto/webhook-reliability-platform/internal/auth"
    "github.com/ducmanhto/webhook-reliability-platform/internal/config"
    "github.com/ducmanhto/webhook-reliability-platform/internal/domain"
    "github.com/ducmanhto/webhook-reliability-platform/internal/ids"
    "github.com/ducmanhto/webhook-reliability-platform/internal/store"
)

func main() {
    cfg, err := config.Load()
    if err != nil {
        log.Fatal(err)
    }
    ctx := context.Background()
    dynamo, err := store.NewDynamoStore(ctx, cfg.AWSRegion, cfg.TableName, cfg.DynamoDBEndpoint)
    if err != nil {
        log.Fatal(err)
    }

    customerID, _ := ids.New("cust")
    apiKey, _ := ids.New("api")
    hashed := auth.HashAPIKey(apiKey)

    now := domain.NowString(time.Now())
    customer := domain.Customer{
        PK:         "CUSTOMER#" + customerID,
        SK:         "PROFILE",
        EntityType: "CUSTOMER",
        CustomerID: customerID,
        Name:       "Test Customer",
        CreatedAt:  now,
    }
    keyRecord := domain.APIKeyRecord{
        PK:         "APIKEY#" + hashed,
        SK:         "PROFILE",
        EntityType: "APIKEY",
        CustomerID: customerID,
        Enabled:    true,
        CreatedAt:  now,
    }
    if err := dynamo.CreateCustomer(ctx, customer, keyRecord); err != nil {
        log.Fatal(err)
    }
    log.Printf("Customer created: %s", customerID)
    log.Printf("API Key: %s", apiKey)
    log.Println("Store this key securely; it will not be shown again.")
}