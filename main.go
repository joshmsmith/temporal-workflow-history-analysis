package main

import (
	"context"
	"encoding/json"
	"fleet-analyzer/activities"
	"fleet-analyzer/workflows"
	"fmt"
	"log"
	"os"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/secretsmanager"
	"github.com/jackc/pgx/v5/pgxpool"
	"go.temporal.io/sdk/contrib/aws/lambdaworker"
	"go.temporal.io/sdk/contrib/sysinfo"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
)

func main() {
	ctx := context.Background()

	awsCfg, err := config.LoadDefaultConfig(ctx)
	if err != nil {
		log.Fatalf("load AWS config: %v", err)
	}

	var s3Opts []func(*s3.Options)
	if ep := os.Getenv("AWS_ENDPOINT_URL"); ep != "" {
		s3Opts = append(s3Opts, func(o *s3.Options) {
			o.BaseEndpoint = &ep
			o.UsePathStyle = true
		})
	}

	// Fetch DB credentials from Secrets Manager and open a pgx connection pool.
	smClient := secretsmanager.NewFromConfig(awsCfg)
	secretOut, err := smClient.GetSecretValue(ctx, &secretsmanager.GetSecretValueInput{
		SecretId: aws.String(os.Getenv("PG_SECRET_ARN")),
	})
	if err != nil {
		log.Fatalf("fetch DB credentials: %v", err)
	}
	var dbCreds struct {
		Username string `json:"username"`
		Password string `json:"password"`
	}
	if err := json.Unmarshal([]byte(aws.ToString(secretOut.SecretString)), &dbCreds); err != nil {
		log.Fatalf("parse DB credentials: %v", err)
	}
	pgDSN := fmt.Sprintf(
		"host=%s port=5432 user=%s password=%s dbname=%s sslmode=require",
		os.Getenv("PG_HOST"), dbCreds.Username, dbCreds.Password, os.Getenv("PG_DB"),
	)
	pgPool, err := pgxpool.New(ctx, pgDSN)
	if err != nil {
		log.Fatalf("create pg pool: %v", err)
	}

	acts := &activities.Activities{
		S3Client: s3.NewFromConfig(awsCfg, s3Opts...),
		PGPool:   pgPool,
		Bucket:   os.Getenv("S3_BUCKET"),
		Prefix:   os.Getenv("S3_PREFIX"),
	}

	lambdaworker.RunWorker(
		// DeploymentName + BuildID must match the entry registered in Temporal
		// Cloud's Deployments page — invocation routing uses these, not task
		// queue or function ARN.
		worker.WorkerDeploymentVersion{
			DeploymentName: "analyzer-lambda-worker",
			BuildID:        "1.0.0",
		},
		func(ctx *lambdaworker.Options) error {
			ctx.TaskQueue = "fleet-analyzer"
			ctx.WorkerOptions.DeploymentOptions.DefaultVersioningBehavior = workflow.VersioningBehaviorAutoUpgrade

			// Kept low to fit under Temporal Cloud's per-namespace RPS ceiling.
			// Each poller / heartbeat / completion is an RPC; at fleet scale ×
			// many Lambdas the request rate saturates the namespace and the
			// server returns DeadlineExceeded / Unavailable, which the SDK
			// retries, which adds more requests, which makes it worse. Halving
			// activity-side values cuts per-Lambda RPC volume; Cloud's invoker
			// scales out across more Lambdas to absorb the same throughput.
			//
			// MaxConcurrentWorkflowTaskPollers stays at 2 — that's the SDK's
			// hard minimum (one for sticky cache, one for non-sticky); setting
			// it to 1 panics with "cannot set MaxConcurrentWorkflowTaskPollers
			// to 1" in NewAggregatedWorker.
			ctx.WorkerOptions.MaxConcurrentActivityExecutionSize = 5
			ctx.WorkerOptions.MaxConcurrentActivityTaskPollers = 1
			ctx.WorkerOptions.MaxConcurrentWorkflowTaskPollers = 2
			ctx.WorkerOptions.SysInfoProvider = sysinfo.SysInfoProvider()

			ctx.RegisterWorkflow(workflows.CoordinatorWorkflow)
			ctx.RegisterWorkflow(workflows.AnalyzePageWorkflow)
			ctx.RegisterWorkflow(workflows.AnalyzeFileWorkflow)
			ctx.RegisterWorkflow(workflows.ReadDayTableWorkflow)
			ctx.RegisterWorkflow(workflows.ReadMonthTableWorkflow)
			ctx.RegisterActivity(acts)
			return nil
		},
	)
}
