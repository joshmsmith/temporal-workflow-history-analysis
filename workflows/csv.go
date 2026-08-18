package workflows

import (
	"bytes"
	"encoding/csv"
	"strconv"

	"fleet-analyzer/model"
)

func formatDayRowsCSV(rows []model.DaySummaryRow) string {
	var buf bytes.Buffer
	w := csv.NewWriter(&buf)
	_ = w.Write([]string{
		"billing_day", "namespace", "workflow_type", "customertype",
		"total_workflows", "total_billable_actions",
		"total_active_byte_secs", "total_retained_byte_secs",
	})
	for _, r := range rows {
		_ = w.Write([]string{
			r.BillingDay, r.Namespace, r.WorkflowType, r.CustomerType,
			strconv.FormatInt(r.TotalWorkflows, 10),
			strconv.FormatInt(r.TotalBillableActions, 10),
			strconv.FormatFloat(r.TotalActiveByteSecs, 'f', 2, 64),
			strconv.FormatFloat(r.TotalRetainedByteSecs, 'f', 2, 64),
		})
	}
	w.Flush()
	return buf.String()
}

func formatMonthRowsCSV(rows []model.MonthSummaryRow) string {
	var buf bytes.Buffer
	w := csv.NewWriter(&buf)
	_ = w.Write([]string{
		"month", "namespace", "workflow_type", "customertype",
		"total_workflows", "total_billable_actions",
		"total_active_byte_secs", "total_retained_byte_secs",
	})
	for _, r := range rows {
		_ = w.Write([]string{
			r.Month, r.Namespace, r.WorkflowType, r.CustomerType,
			strconv.FormatInt(r.TotalWorkflows, 10),
			strconv.FormatInt(r.TotalBillableActions, 10),
			strconv.FormatFloat(r.TotalActiveByteSecs, 'f', 2, 64),
			strconv.FormatFloat(r.TotalRetainedByteSecs, 'f', 2, 64),
		})
	}
	w.Flush()
	return buf.String()
}
