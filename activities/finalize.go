package activities

import (
	"context"
	"fmt"

	"fleet-analyzer/model"
)

// RefreshAnalyticsViews runs REFRESH MATERIALIZED VIEW CONCURRENTLY for one
// view. Called twice by CoordinatorWorkflow (once per view) so each refresh
// gets its own Lambda invocation and 15-minute execution window.
// CONCURRENTLY holds only a ShareUpdateExclusiveLock so concurrent reads
// are never blocked.
func (a *Activities) RefreshAnalyticsViews(ctx context.Context, view string) error {
	if _, err := a.PGPool.Exec(ctx, "REFRESH MATERIALIZED VIEW CONCURRENTLY "+view); err != nil {
		return fmt.Errorf("refresh materialized view %s: %w", view, err)
	}
	return nil
}

// FinalizeRun returns aggregate totals across the entire deduped wf_analysis_by_day
// table. It is not called automatically by CoordinatorWorkflow — that workflow
// accumulates totals in-memory from page results. FinalizeRun is available as
// a diagnostic utility: invoke it directly via the CLI or SDK to get
// authoritative DB-side counts across all stored workflow executions.
// ** deprecated **: this activity is no longer used by the coordinator workflow, which now accumulates totals in-memory from page results. It is retained for diagnostic purposes only.
func (a *Activities) FinalizeRun(ctx context.Context, _ model.FinalizeInput) (*model.FinalizeOutput, error) {
	var (
		totalWorkflows int64
		out            model.FinalizeOutput
	)
	err := a.PGPool.QueryRow(ctx, `
		SELECT
			COUNT(DISTINCT (wf_id, wf_run_id))::bigint,
			COALESCE(SUM(billable_actions), 0),
			COALESCE(SUM(active_byte_secs),   0),
			COALESCE(SUM(retained_byte_secs), 0)
		FROM wf_analysis_by_day
	`).Scan(
		&totalWorkflows,
		&out.BillableActions,
		&out.ActiveByteSecs,
		&out.RetainedByteSecs,
	)
	if err != nil {
		return nil, fmt.Errorf("aggregate wf_analysis: %w", err)
	}
	out.TotalWorkflows = int(totalWorkflows)
	return &out, nil
}
