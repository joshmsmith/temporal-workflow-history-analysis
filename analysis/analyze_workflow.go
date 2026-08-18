package analysis

import (
	"time"

	"github.com/temporalio/action/action"
	"github.com/temporalio/saas-control-plane/cmn/billinganalyzer"
	historypb "go.temporal.io/api/history/v1"
)

// WorkflowDayMetrics is the per-billing-day output of AnalyzeWorkflow.
// One element is produced for each UTC calendar day the workflow was alive.
//
// WfStartDate and WfEndDate are the same across every element for a given
// execution; they are repeated so each element is self-contained.
//
// ActiveByteSecs is open-storage byte-seconds for the billing-day window only.
//
// RetainedByteSecs for this analysis (from export) is always 0 — see the note
// in the README for why. The field is kept for schema compatibility.
type WorkflowDayMetrics struct {
	WorkflowType     string
	CustomerType     string
	WfStartDate      time.Time
	WfEndDate        time.Time
	BillingDay       time.Time
	BillableActions  int
	ActiveByteSecs   float64
	RetainedByteSecs float64
}

// UnknownWorkflowType is the bucket used when GetWorkflowType returns "".
const UnknownWorkflowType = "unknown"

// UnknownCustomerType is the bucket used when a workflow has no CustomerType search attribute.
const UnknownCustomerType = "unknown"

// AnalyzeWorkflow splits one workflow history into per-billing-day metrics.
// It returns one WorkflowDayMetrics per UTC calendar day from the day of the
// first event to the day of the last event, inclusive. Each element's window
// is [max(startTime, dayStart), min(endTime, dayEnd)]. Caller must ensure
// hist has at least 2 events.
func AnalyzeWorkflow(hist *historypb.History) []WorkflowDayMetrics {
	events := hist.Events
	startTime := events[0].EventTime.AsTime()
	endTime := events[len(events)-1].EventTime.AsTime()

	wfType := GetWorkflowType(events)
	if wfType == "" {
		wfType = UnknownWorkflowType
	}
	customerType := GetSearchAttribute(events, "CustomerType")

	startDay := startTime.UTC().Truncate(24 * time.Hour)
	endDay := endTime.UTC().Truncate(24 * time.Hour)

	var result []WorkflowDayMetrics
	for billingDay := startDay; !billingDay.After(endDay); billingDay = billingDay.Add(24 * time.Hour) {
		dayStart := billingDay
		if startTime.After(dayStart) {
			dayStart = startTime
		}
		dayEnd := billingDay.Add(24 * time.Hour)
		if endTime.Before(dayEnd) {
			dayEnd = endTime
		}

		storage := billinganalyzer.GetBillableStorage(events, dayStart, dayEnd)
		actions := billinganalyzer.GetBillableActions(events, dayStart, dayEnd, action.EnvProd)

		result = append(result, WorkflowDayMetrics{
			WorkflowType:     wfType,
			CustomerType:     customerType,
			WfStartDate:      startTime,
			WfEndDate:        endTime,
			BillingDay:       billingDay,
			BillableActions:  actions.Total,
			ActiveByteSecs:   storage.OpenStorageInByteSeconds,
			RetainedByteSecs: storage.ClosedStorageInByteSeconds,
		})
	}
	return result
}
