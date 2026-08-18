package workflows

import (
	"fmt"
	"time"

	"fleet-analyzer/activities"
	"fleet-analyzer/model"

	"go.temporal.io/sdk/workflow"
)

// AnalyzePageWorkflow supervises one S3 page worth of files. It re-fetches
// the page from the input continuation token (the coordinator can't pass
// the 1000-key list without blowing the per-workflow-task gRPC payload
// limit), dispatches one AnalyzeFileWorkflow per key, and waits for them
// all to complete. Waiting (instead of ABANDONing) means the supervisor
// outlives every child, so children can't be lost on parent close.
//
// Query "progress" returns a *model.AnalyzePageOutput with counts accumulated
// as each child AnalyzeFileWorkflow completes.
func AnalyzePageWorkflow(ctx workflow.Context, input model.AnalyzePageInput) (*model.AnalyzePageOutput, error) {
	logger := workflow.GetLogger(ctx)

	var progress model.AnalyzePageOutput
	if err := workflow.SetQueryHandler(ctx, "progress", func() (*model.AnalyzePageOutput, error) {
		return &progress, nil
	}); err != nil {
		return nil, fmt.Errorf("register progress query: %w", err)
	}

	laoList := workflow.LocalActivityOptions{
		StartToCloseTimeout: 30 * time.Second,
		RetryPolicy:         &defaultRetryPolicy,
	}
	ctxList := workflow.WithLocalActivityOptions(ctx, laoList)
	var acts *activities.Activities

	var page model.ListS3PageOutput
	if err := workflow.ExecuteLocalActivity(ctxList, acts.ListS3Page, model.ListS3PageInput{
		ContinuationToken: input.ContinuationToken,
		StartDate:         input.StartDate,
		EndDate:           input.EndDate,
		ReprocessAll:      input.ReprocessAll,
	}).Get(ctx, &page); err != nil {
		return nil, fmt.Errorf("list S3 page: %w", err)
	}

	logger.Info("page supervisor start", "keys", len(page.Keys), "runID", input.RunID)
	progress.TotalFiles = len(page.Keys)

	futures := make([]workflow.ChildWorkflowFuture, 0, len(page.Keys))
	for _, key := range page.Keys {
		childID := fmt.Sprintf("analyze-%s-%s", input.RunID, hashKey(key))
		childCtx := workflow.WithChildOptions(ctx, workflow.ChildWorkflowOptions{
			WorkflowID: childID,
			TaskQueue:  "fleet-analyzer",
			// No ABANDON — supervisor waits for completion, so default
			// TERMINATE-on-parent-close never fires.
		})
		f := workflow.ExecuteChildWorkflow(childCtx, AnalyzeFileWorkflow, model.AnalyzeFileInput{
			S3Key:             key,
			RunID:             input.RunID,
			Retention:         input.Retention,
			StorageRateGBHour: input.StorageRateGBHour,
		})
		futures = append(futures, f)
	}

	var completed, failed int
	for _, f := range futures {
		var fileOut model.AnalyzeFileOutput
		if err := f.Get(ctx, &fileOut); err != nil {
			failed++
			continue
		}
		completed++
		progress.FilesAnalyzed++
		progress.WorkflowsAnalyzed += fileOut.WorkflowsAnalyzed
		progress.BillableActions += fileOut.BillableActions
		progress.ActiveByteSecs += fileOut.ActiveByteSecs
		progress.RetainedByteSecs += fileOut.RetainedByteSecs
	}
	logger.Info("page supervisor complete", "completed", completed, "failed", failed)
	return &progress, nil
}
