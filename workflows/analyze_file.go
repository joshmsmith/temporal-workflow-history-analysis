package workflows

import (
	"fmt"
	"time"

	"fleet-analyzer/activities"
	"fleet-analyzer/model"

	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"
)

// AnalyzeFileWorkflow processes a single S3 export file. It runs one activity
// that downloads the file, analyzes each workflow execution, and writes
// aggregated results to PostgreSQL.
//
// Query "progress" returns a *model.AnalyzeFileOutput with the counts from the
// completed activity (zero values while the activity is still running).
func AnalyzeFileWorkflow(ctx workflow.Context, input model.AnalyzeFileInput) (*model.AnalyzeFileOutput, error) {
	var result model.AnalyzeFileOutput
	if err := workflow.SetQueryHandler(ctx, "progress", func() (*model.AnalyzeFileOutput, error) {
		return &result, nil
	}); err != nil {
		return nil, fmt.Errorf("register progress query: %w", err)
	}

	ao := workflow.ActivityOptions{
		StartToCloseTimeout: 10 * time.Minute,
		// 8 min heartbeat tolerance — the activity heartbeats after S3 download,
		// after proto unmarshal, and every 10 workflows. The dominant risk is a
		// slow S3 GetObject on a large file; 8 min covers multi-GB exports while
		// still catching a genuinely stuck worker within a reasonable window.
		HeartbeatTimeout: 8 * time.Minute,
		RetryPolicy: &temporal.RetryPolicy{
			InitialInterval:    2 * time.Second,
			BackoffCoefficient: 2.0,
			MaximumInterval:    10 * time.Minute,
			MaximumAttempts:    30,
		},
	}
	ctx = workflow.WithActivityOptions(ctx, ao)

	var acts *activities.Activities
	if err := workflow.ExecuteActivity(ctx, acts.AnalyzeExportFile, input).Get(ctx, &result); err != nil {
		return nil, fmt.Errorf("analyze %s: %w", input.S3Key, err)
	}
	return &result, nil
}
