package workflows

import (
	"crypto/sha256"
	"fmt"
	"regexp"
	"time"

	"fleet-analyzer/activities"
	"fleet-analyzer/model"

	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"
)

// wfIDDateRe matches an RFC3339 timestamp suffix in a workflow ID, e.g. "...-2026-08-01T18:13:15Z".
var wfIDDateRe = regexp.MustCompile(`(\d{4}-\d{2}-\d{2})T\d{2}:\d{2}:\d{2}Z?$`)

// extractDateFromWorkflowID returns the YYYY-MM-DD date embedded in a scheduled
// workflow ID (e.g. "fleet-analyzer-daily-2026-08-01T18:13:15Z" → "2026-08-01").
func extractDateFromWorkflowID(wfID string) string {
	if m := wfIDDateRe.FindStringSubmatch(wfID); m != nil {
		return m[1]
	}
	return ""
}

// CoordinatorWorkflow runs the whole analysis in a single execution. It walks
// S3 once, fans out one AnalyzePageWorkflow child per page with a sliding
// concurrency window, waits for them all, then computes the cost estimate.
// Per-task gRPC payload stays small because each child input carries only a
// continuation token, not the ~1000-key slice.
//
// Continue-As-New is not required. History grows by ~3 events per page
// (ChildWorkflowExecutionScheduled, Started, Completed). Even at 10,000 pages
// (~10M files) that is ~30,000 events — well under Temporal's 50k-event
// warning threshold. CaN would only be necessary for workflows that loop
// indefinitely across many runs, accumulating history over time; this workflow
// is a single-shot fan-out that returns when all children finish.
//
// Query "progress" returns a *model.CoordinatorOutput whose fields are updated
// incrementally as page child-workflows complete. EstimatedCostUSD is set after
// all page supervisors finish.
func CoordinatorWorkflow(ctx workflow.Context, input model.CoordinatorInput) (*model.CoordinatorOutput, error) {
	logger := workflow.GetLogger(ctx)

	if input.RunID == "" {
		input.RunID = workflow.GetInfo(ctx).WorkflowExecution.ID
	}

	var progress model.CoordinatorOutput
	if err := workflow.SetQueryHandler(ctx, "progress", func() (*model.CoordinatorOutput, error) {
		return &progress, nil
	}); err != nil {
		return nil, fmt.Errorf("register progress query: %w", err)
	}

	// Declared here so the "dates" query closure captures them by reference.
	startDate := input.StartDate
	endDate := input.EndDate
	if err := workflow.SetQueryHandler(ctx, "dates", func() (map[string]string, error) {
		return map[string]string{"startDate": startDate, "endDate": endDate}, nil
	}); err != nil {
		return nil, fmt.Errorf("register dates query: %w", err)
	}

	storageRate := input.StorageRateGBHour
	if storageRate == 0 {
		storageRate = model.DefaultStorageRateGBHour
	}

	// Resolve date defaults deterministically using workflow.Now so replays
	// produce the same values as the original execution.
	if !input.ReprocessAll {
		now := workflow.Now(ctx).UTC()
		if endDate == "" {
			if d := extractDateFromWorkflowID(workflow.GetInfo(ctx).WorkflowExecution.ID); d != "" {
				endDate = d
			} else {
				endDate = now.AddDate(0, 0, -1).Format("2006-01-02")
			}
		}
		if startDate == "" {
			end, _ := time.Parse("2006-01-02", endDate)
			startDate = end.AddDate(0, 0, -2).Format("2006-01-02")
		}
	}
	logger.Info("date filter", "startDate", startDate, "endDate", endDate, "reprocessAll", input.ReprocessAll)

	// StartToCloseTimeout covers the full S3 walk; HeartbeatTimeout is short
	// because the activity heartbeats after every page (~500 ms each), so a
	// 30-second gap means the worker is genuinely stuck.
	aoList := workflow.ActivityOptions{
		StartToCloseTimeout: 5 * time.Minute,
		// 2 min — S3 ListObjects calls can spike under load; 30 s was too tight.
		HeartbeatTimeout: 2 * time.Minute,
		RetryPolicy:      &defaultRetryPolicy,
	}
	ctxList := workflow.WithActivityOptions(ctx, aoList)
	var acts *activities.Activities

	var pages model.ListAllPagesOutput
	if err := workflow.ExecuteActivity(ctxList, acts.ListAllS3PageTokens, model.ListAllPagesInput{
		StartDate:    startDate,
		EndDate:      endDate,
		ReprocessAll: input.ReprocessAll,
	}).Get(ctx, &pages); err != nil {
		return nil, fmt.Errorf("list all S3 page tokens: %w", err)
	}
	logger.Info("walked S3", "pages", len(pages.Pages), "totalFiles", pages.TotalFiles)
	progress.TotalPages = len(pages.Pages)

	const defaultMaxConcurrentPages = 5
	maxPages := input.MaxConcurrentPages
	if maxPages <= 0 {
		maxPages = defaultMaxConcurrentPages
	}

	// sel.Select is the correct yield point for the sliding window: it blocks
	// until the SDK delivers a child completion event and fires the registered
	// callback before returning. This avoids the workflow.Go+channel pattern
	// which batched all ScheduleChildWorkflow commands before any coroutine ran.
	sel := workflow.NewSelector(ctx)
	var failed, inFlight int

	for i, p := range pages.Pages {
		if inFlight >= maxPages {
			sel.Select(ctx)
		}
		pageID := fmt.Sprintf("page-%s-%04d", input.RunID, i)
		pageCtx := workflow.WithChildOptions(ctx, workflow.ChildWorkflowOptions{
			WorkflowID: pageID,
			TaskQueue:  "fleet-analyzer",
		})
		f := workflow.ExecuteChildWorkflow(pageCtx, AnalyzePageWorkflow, model.AnalyzePageInput{
			ContinuationToken:  p.ContinuationToken,
			RunID:              input.RunID,
			Retention:          input.Retention,
			StorageRateGBHour:  input.StorageRateGBHour,
			StartDate:          startDate,
			EndDate:            endDate,
			ReprocessAll:       input.ReprocessAll,
		})
		inFlight++
		sel.AddFuture(f, func(fut workflow.Future) {
			var out model.AnalyzePageOutput
			err := fut.Get(ctx, &out)
			inFlight--
			if err != nil {
				failed++
				return
			}
			progress.PagesAnalyzed++
			progress.FilesAnalyzed += out.FilesAnalyzed
			progress.WorkflowsAnalyzed += out.WorkflowsAnalyzed
			progress.BillableActions += out.BillableActions
			progress.ActiveByteSecs += out.ActiveByteSecs
			progress.RetainedByteSecs += out.RetainedByteSecs
		})
	}
	logger.Info("dispatched all supervisors", "count", len(pages.Pages), "maxConcurrent", maxPages)

	for inFlight > 0 {
		sel.Select(ctx)
	}
	logger.Info("all supervisors finished", "completed", progress.PagesAnalyzed, "failed", failed)

	// Refresh the materialized views so ReadDayTableWorkflow / ReadMonthTableWorkflow
	// see current data. Each view is refreshed in a separate activity so each
	// gets its own invocation time, and it's set to 14 min (Lambda max is 15 min). No retries: the
	// refresh takes the full window; retrying would stack redundant rebuilds.
	// Both refreshes are non-fatal — coordinator result is still valid if they fail.
	// if this fails, the next scheduled run will refresh the views again.
	aoRefresh := workflow.ActivityOptions{
		StartToCloseTimeout: 14 * time.Minute,
		RetryPolicy:         &temporal.RetryPolicy{MaximumAttempts: 1},
	}
	ctxRefresh := workflow.WithActivityOptions(ctx, aoRefresh)
	// Fire both refreshes concurrently — they target separate views and each
	// runs on its own Lambda invocation.
	views := []string{"wf_by_day", "wf_by_month"}
	refreshFutures := make([]workflow.Future, len(views))
	for i, view := range views {
		refreshFutures[i] = workflow.ExecuteActivity(ctxRefresh, acts.RefreshAnalyticsViews, view)
	}
	for i, f := range refreshFutures {
		if err := f.Get(ctx, nil); err != nil {
			logger.Warn("refresh analytics views failed", "view", views[i], "error", err)
		}
	}

	progress.EstimatedCostUSD = model.CostFor(progress.ActiveByteSecs+progress.RetainedByteSecs, storageRate)

	logger.Info("coordinator complete", "totalDispatched", pages.TotalFiles,
		"billableActions", progress.BillableActions, "estimatedCostUSD", progress.EstimatedCostUSD)
	return &progress, nil
}

func hashKey(key string) string {
	//workflowcheck:ignore — sha256 is a pure function; crypto/* import is a false positive
	h := sha256.Sum256([]byte(key))
	return fmt.Sprintf("%x", h[:6])
}

var defaultRetryPolicy = temporal.RetryPolicy{
	InitialInterval:    time.Second,
	BackoffCoefficient: 2.0,
	MaximumAttempts:    5,
}
