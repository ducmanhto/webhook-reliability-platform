package main

import (
    "context"
    "errors"
    "log"
    "os"
    "time"
    "github.com/aws/aws-sdk-go-v2/aws"
    awsconfig "github.com/aws/aws-sdk-go-v2/config"
    "github.com/aws/aws-sdk-go-v2/service/dynamodb"
    "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
)

func main() {
    ctx := context.Background()
    region := env("AWS_REGION", "us-west-2")
    tableName := env("TABLE_NAME", "WebhookPlatform")
    endpoint := os.Getenv("DYNAMODB_ENDPOINT")

    cfg, _ := awsconfig.LoadDefaultConfig(ctx, awsconfig.WithRegion(region))
    client := dynamodb.NewFromConfig(cfg, func(o *dynamodb.Options) {
        if endpoint != "" {
            o.BaseEndpoint = aws.String(endpoint)
        }
    })

    for attempt := 1; attempt <= 15; attempt++ {
        _, err := client.CreateTable(ctx, &dynamodb.CreateTableInput{
            TableName: aws.String(tableName),
            AttributeDefinitions: []types.AttributeDefinition{
                {AttributeName: aws.String("PK"), AttributeType: types.ScalarAttributeTypeS},
                {AttributeName: aws.String("SK"), AttributeType: types.ScalarAttributeTypeS},
                {AttributeName: aws.String("GSI1PK"), AttributeType: types.ScalarAttributeTypeS},
                {AttributeName: aws.String("GSI1SK"), AttributeType: types.ScalarAttributeTypeS},
            },
            KeySchema: []types.KeySchemaElement{
                {AttributeName: aws.String("PK"), KeyType: types.KeyTypeHash},
                {AttributeName: aws.String("SK"), KeyType: types.KeyTypeRange},
            },
            GlobalSecondaryIndexes: []types.GlobalSecondaryIndex{
                {
                    IndexName: aws.String("GSI1"),
                    KeySchema: []types.KeySchemaElement{
                        {AttributeName: aws.String("GSI1PK"), KeyType: types.KeyTypeHash},
                        {AttributeName: aws.String("GSI1SK"), KeyType: types.KeyTypeRange},
                    },
                    Projection: &types.Projection{ProjectionType: types.ProjectionTypeAll},
                    ProvisionedThroughput: &types.ProvisionedThroughput{
                        ReadCapacityUnits:  aws.Int64(1),
                        WriteCapacityUnits: aws.Int64(1),
                    },
                },
            },
            ProvisionedThroughput: &types.ProvisionedThroughput{
                ReadCapacityUnits:  aws.Int64(1),
                WriteCapacityUnits: aws.Int64(1),
            },
        })
        if err == nil {
            log.Printf("Table %s created", tableName)
            return
        }
        var alreadyExists *types.ResourceInUseException
        if errors.As(err, &alreadyExists) {
            log.Printf("Table %s already exists", tableName)
            return
        }
        log.Printf("Attempt %d failed: %v", attempt, err)
        time.Sleep(2 * time.Second)
    }
    log.Fatal("Could not create table")
}

func env(key, fallback string) string {
    if v := os.Getenv(key); v != "" {
        return v
    }
    return fallback
}