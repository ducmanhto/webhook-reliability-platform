package main

import (
	"context"
	"fmt"
	"github.com/ducmanhto/webhook-reliability-platform/internal/auth"
	"github.com/ducmanhto/webhook-reliability-platform/internal/config"
	"github.com/ducmanhto/webhook-reliability-platform/internal/domain"
	"github.com/ducmanhto/webhook-reliability-platform/internal/ids"
	"github.com/ducmanhto/webhook-reliability-platform/internal/store"
	"log"
	"os"
	"time"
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

	customerID := os.Getenv("SEED_CUSTOMER_ID")
	if customerID == "" {
		customerID, err = ids.New("cust")
		if err != nil {
			log.Fatal(err)
		}
	}

	apiKey := os.Getenv("SEED_API_KEY")
	if apiKey == "" {
		apiKey, err = ids.New("api")
		if err != nil {
			log.Fatal(err)
		}
	}

	name := os.Getenv("SEED_CUSTOMER_NAME")
	if name == "" {
		name = "Test Customer"
	}

	now := domain.NowString(time.Now())
	customer := domain.Customer{
		PK:         "CUSTOMER#" + customerID,
		SK:         "PROFILE",
		EntityType: "CUSTOMER",
		CustomerID: customerID,
		Name:       name,
		CreatedAt:  now,
	}
	keyRecord := domain.APIKeyRecord{
		PK:         "APIKEY#" + auth.HashAPIKey(apiKey),
		SK:         "PROFILE",
		EntityType: "APIKEY",
		CustomerID: customerID,
		Enabled:    true,
		CreatedAt:  now,
	}

	if err := dynamo.CreateCustomer(ctx, customer, keyRecord); err != nil {
		log.Fatal(err)
	}
	fmt.Printf("CUSTOMER_ID=%s\n", customerID)
	fmt.Printf("API_KEY=%s\n", apiKey)
	fmt.Println("Store this API key securely; it will not be recoverable from DynamoDB.")
}
