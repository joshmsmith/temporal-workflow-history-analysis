package workflows

import (
	"fmt"
	"time"

	"fleet-analyzer/activities"
	"fleet-analyzer/model"

	"go.temporal.io/sdk/workflow"
)

// ReadDayTableWorkflow queries the wf_by_day view for rows matching the input
// filters and returns the raw rows, aggregate totals, and a pre-formatted CSV
// string. All filter fields are optional.
//
// The "csv" query handler exposes the same CSV while the workflow is open:
//
//	temporal workflow query --workflow-id <id> --query-type csv
func ReadDayTableWorkflow(ctx workflow.Context, input model.ReadDayTableInput) (*model.ReadDayTableResult, error) {
	// rows is updated after the activity; the query handler reads it via closure.
	var rows []model.DaySummaryRow
	if err := workflow.SetQueryHandler(ctx, "csv", func() (string, error) {
		return formatDayRowsCSV(rows), nil
	}); err != nil {
		return nil, fmt.Errorf("register csv query: %w", err)
	}

	ao := workflow.ActivityOptions{
		StartToCloseTimeout: 5 * time.Minute,
		HeartbeatTimeout:    2 * time.Minute,
		RetryPolicy:         &defaultRetryPolicy,
	}
	ctx = workflow.WithActivityOptions(ctx, ao)

	var acts *activities.Activities
	if err := workflow.ExecuteActivity(ctx, acts.QueryDayTable, input).Get(ctx, &rows); err != nil {
		return nil, fmt.Errorf("query day table: %w", err)
	}

	var totals model.AggregateTotals
	for _, r := range rows {
		totals.TotalWorkflows += r.TotalWorkflows
		totals.TotalBillableActions += r.TotalBillableActions
		totals.TotalActiveByteSecs += r.TotalActiveByteSecs
		totals.TotalRetainedByteSecs += r.TotalRetainedByteSecs
	}
	return &model.ReadDayTableResult{Rows: rows, Totals: totals, CSV: formatDayRowsCSV(rows)}, nil
}
