package activities

import (
	"context"
	"fmt"
	"time"

	"fleet-analyzer/model"

	"go.temporal.io/sdk/activity"
)

// QueryDayTable queries the wf_by_day view with optional filters and returns
// one DaySummaryRow per matching (date, namespace, workflowType, customerType)
// combination. The activity heartbeats every 500 rows to detect stuck workers.
func (a *Activities) QueryDayTable(ctx context.Context, input model.ReadDayTableInput) ([]model.DaySummaryRow, error) {
	q := `SELECT period::text, namespace, workflow_type, customertype,
		      total_workflows, total_billable_actions,
		      total_active_byte_secs, total_retained_byte_secs
		  FROM wf_by_day
		  WHERE 1=1`
	var args []any
	n := 0
	param := func() string { n++; return fmt.Sprintf("$%d", n) }

	if input.StartDate != "" && input.EndDate != "" {
		q += fmt.Sprintf(" AND period BETWEEN %s AND %s", param(), param())
		args = append(args, input.StartDate, input.EndDate)
	} else if input.StartDate != "" {
		q += fmt.Sprintf(" AND period >= %s", param())
		args = append(args, input.StartDate)
	} else if input.EndDate != "" {
		q += fmt.Sprintf(" AND period <= %s", param())
		args = append(args, input.EndDate)
	}
	if input.Namespace != "" {
		q += fmt.Sprintf(" AND namespace = %s", param())
		args = append(args, input.Namespace)
	}
	if input.WorkflowType != "" {
		q += fmt.Sprintf(" AND workflow_type = %s", param())
		args = append(args, input.WorkflowType)
	}
	if input.CustomerType != "" {
		q += fmt.Sprintf(" AND customertype = %s", param())
		args = append(args, input.CustomerType)
	}
	q += " ORDER BY period, namespace, workflow_type, customertype"

	// Heartbeat every 30 s so a slow query or lock wait doesn't trip the timeout.
	hbStop := make(chan struct{})
	go func() {
		t := time.NewTicker(30 * time.Second)
		defer t.Stop()
		for {
			select {
			case <-t.C:
				activity.RecordHeartbeat(ctx, "query in progress")
			case <-hbStop:
				return
			}
		}
	}()
	defer close(hbStop)

	rows, err := a.PGPool.Query(ctx, q, args...)
	if err != nil {
		return nil, fmt.Errorf("query wf_by_day: %w", err)
	}
	defer rows.Close()

	var result []model.DaySummaryRow
	for rows.Next() {
		var r model.DaySummaryRow
		if err := rows.Scan(
			&r.BillingDay, &r.Namespace, &r.WorkflowType, &r.CustomerType,
			&r.TotalWorkflows, &r.TotalBillableActions,
			&r.TotalActiveByteSecs, &r.TotalRetainedByteSecs,
		); err != nil {
			return nil, fmt.Errorf("scan wf_by_day row: %w", err)
		}
		result = append(result, r)
		if len(result)%500 == 0 {
			activity.RecordHeartbeat(ctx, len(result))
		}
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate wf_by_day rows: %w", err)
	}
	return result, nil
}

// QueryMonthTable queries the wf_by_month view with optional filters and returns
// one MonthSummaryRow per matching (month, namespace, workflowType, customerType)
// combination. StartMonth / EndMonth are "YYYY-MM" strings. The activity
// heartbeats every 500 rows.
func (a *Activities) QueryMonthTable(ctx context.Context, input model.ReadMonthTableInput) ([]model.MonthSummaryRow, error) {
	q := `SELECT period, namespace, workflow_type, customertype,
		      total_workflows, total_billable_actions,
		      total_active_byte_secs, total_retained_byte_secs
		  FROM wf_by_month
		  WHERE 1=1`
	var args []any
	n := 0
	param := func() string { n++; return fmt.Sprintf("$%d", n) }

	if input.StartMonth != "" && input.EndMonth != "" {
		q += fmt.Sprintf(" AND period BETWEEN %s AND %s", param(), param())
		args = append(args, input.StartMonth, input.EndMonth)
	} else if input.StartMonth != "" {
		q += fmt.Sprintf(" AND period >= %s", param())
		args = append(args, input.StartMonth)
	} else if input.EndMonth != "" {
		q += fmt.Sprintf(" AND period <= %s", param())
		args = append(args, input.EndMonth)
	}
	if input.Namespace != "" {
		q += fmt.Sprintf(" AND namespace = %s", param())
		args = append(args, input.Namespace)
	}
	if input.WorkflowType != "" {
		q += fmt.Sprintf(" AND workflow_type = %s", param())
		args = append(args, input.WorkflowType)
	}
	if input.CustomerType != "" {
		q += fmt.Sprintf(" AND customertype = %s", param())
		args = append(args, input.CustomerType)
	}
	q += " ORDER BY period, namespace, workflow_type, customertype"

	// Heartbeat every 30 s so a slow query or lock wait doesn't trip the timeout.
	hbStop := make(chan struct{})
	go func() {
		t := time.NewTicker(30 * time.Second)
		defer t.Stop()
		for {
			select {
			case <-t.C:
				activity.RecordHeartbeat(ctx, "query in progress")
			case <-hbStop:
				return
			}
		}
	}()
	defer close(hbStop)

	rows, err := a.PGPool.Query(ctx, q, args...)
	if err != nil {
		return nil, fmt.Errorf("query wf_by_month: %w", err)
	}
	defer rows.Close()

	var result []model.MonthSummaryRow
	for rows.Next() {
		var r model.MonthSummaryRow
		if err := rows.Scan(
			&r.Month, &r.Namespace, &r.WorkflowType, &r.CustomerType,
			&r.TotalWorkflows, &r.TotalBillableActions,
			&r.TotalActiveByteSecs, &r.TotalRetainedByteSecs,
		); err != nil {
			return nil, fmt.Errorf("scan wf_by_month row: %w", err)
		}
		result = append(result, r)
		if len(result)%500 == 0 {
			activity.RecordHeartbeat(ctx, len(result))
		}
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate wf_by_month rows: %w", err)
	}
	return result, nil
}
