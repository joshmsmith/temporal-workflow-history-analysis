package model

import "time"

const (
	// DefaultStorageRateGBHour is the fallback storage cost in $/GB-hour
	// applied when CoordinatorInput.StorageRateGBHour is zero.
	DefaultStorageRateGBHour = 0.0195

	// BytesPerGB and SecondsPerHour convert raw byte-seconds (the natural
	// unit out of billinganalyzer.GetBillableStorage) into GB-hours, which
	// the storage rate is denominated in.
	BytesPerGB     = 1024 * 1024 * 1024
	SecondsPerHour = 3600
)

// CostFor converts a byte-seconds value to dollars at the given rate.
// Centralized so analyze, finalize, and the smoketest can't drift.
func CostFor(byteSecs, rateGBHour float64) float64 {
	return byteSecs / BytesPerGB / SecondsPerHour * rateGBHour
}

// CoordinatorInput is the input to the CoordinatorWorkflow.
type CoordinatorInput struct {
	RunID             string        `json:"runID"`
	Retention         time.Duration `json:"retention"`
	StorageRateGBHour float64       `json:"storageRateGBHour"`
	// StartDate and EndDate filter which export files are processed, based on
	// the YYYY/MM/DD date embedded in each S3 export key path (the upload date,
	// not the workflow close date). Format: "YYYY-MM-DD".
	// Both default to today (workflow.Now) when ReprocessAll is false and the
	// field is omitted.
	StartDate string `json:"startDate,omitempty"`
	EndDate   string `json:"endDate,omitempty"`
	// ReprocessAll bypasses date filtering and lists every file under the prefix.
	ReprocessAll bool `json:"reprocessAll,omitempty"`
	// MaxConcurrentPages caps how many AnalyzePageWorkflow children run at once.
	// Defaults to 5 when zero.
	MaxConcurrentPages int `json:"maxConcurrentPages,omitempty"`
}

// AnalyzeFileInput is the input to the AnalyzeFileWorkflow and AnalyzeExportFile activity.
type AnalyzeFileInput struct {
	S3Key             string        `json:"s3Key"`
	RunID             string        `json:"runID"`
	Retention         time.Duration `json:"retention"`
	StorageRateGBHour float64       `json:"storageRateGBHour"`
}

// AnalyzePageInput is the input to AnalyzePageWorkflow. The supervisor
// re-fetches its own S3 page using ContinuationToken instead of receiving
// the keys directly — passing a ~1000-element key slice from the
// coordinator would blow the 4MB per-workflow-task gRPC payload limit.
type AnalyzePageInput struct {
	ContinuationToken string        `json:"continuationToken,omitempty"`
	RunID             string        `json:"runID"`
	Retention         time.Duration `json:"retention"`
	StorageRateGBHour float64       `json:"storageRateGBHour"`
	StartDate         string        `json:"startDate,omitempty"`
	EndDate           string        `json:"endDate,omitempty"`
	ReprocessAll      bool          `json:"reprocessAll,omitempty"`
}

// ListAllPagesInput is the input to the ListAllS3PageTokens activity.
type ListAllPagesInput struct {
	StartDate    string `json:"startDate,omitempty"`
	EndDate      string `json:"endDate,omitempty"`
	ReprocessAll bool   `json:"reprocessAll,omitempty"`
}

// ListS3PageInput is the input to the ListS3Page activity.
type ListS3PageInput struct {
	ContinuationToken string `json:"continuationToken,omitempty"`
	StartDate         string `json:"startDate,omitempty"`
	EndDate           string `json:"endDate,omitempty"`
	ReprocessAll      bool   `json:"reprocessAll,omitempty"`
}

// ListS3PageOutput is the output of the ListS3Page activity.
type ListS3PageOutput struct {
	Keys                  []string `json:"keys"`
	NextContinuationToken string   `json:"nextContinuationToken,omitempty"`
}

// S3PageInfo is one entry in ListAllS3PageTokens's output: the continuation
// token that produces this page (empty for page 1) plus the count of
// non-empty keys S3 returned for it.
type S3PageInfo struct {
	ContinuationToken string `json:"continuationToken,omitempty"`
	KeyCount          int    `json:"keyCount"`
}

// ListAllPagesOutput is the output of ListAllS3PageTokens. The coordinator
// uses it to fan out one supervisor per page in a single workflow task —
// without ever holding the actual key lists in workflow history.
type ListAllPagesOutput struct {
	Pages      []S3PageInfo `json:"pages"`
	TotalFiles int          `json:"totalFiles"`
}

// FinalizeInput is the input to the FinalizeRun activity.
type FinalizeInput struct{}

// AnalyzeFileOutput is the result of the AnalyzeExportFile activity /
// AnalyzeFileWorkflow: per-file aggregate counts.
type AnalyzeFileOutput struct {
	WorkflowsAnalyzed int     `json:"workflowsAnalyzed"`
	BillableActions   int64   `json:"billableActions"`
	ActiveByteSecs    float64 `json:"activeByteSecs"`
	RetainedByteSecs  float64 `json:"retainedByteSecs"`
}

// AnalyzePageOutput is the result of AnalyzePageWorkflow: counts aggregated
// from every file on one S3 page. TotalFiles is set once the page listing
// completes; FilesAnalyzed is accumulated as children finish.
type AnalyzePageOutput struct {
	TotalFiles        int     `json:"totalFiles"`
	FilesAnalyzed     int     `json:"filesAnalyzed"`
	WorkflowsAnalyzed int     `json:"workflowsAnalyzed"`
	BillableActions   int64   `json:"billableActions"`
	ActiveByteSecs    float64 `json:"activeByteSecs"`
	RetainedByteSecs  float64 `json:"retainedByteSecs"`
}

// FinalizeOutput is the result of the FinalizeRun activity: totals derived
// from scanning the deduped wf_analysis table.
type FinalizeOutput struct {
	TotalWorkflows   int     `json:"totalWorkflows"`
	BillableActions  int64   `json:"billableActions"`
	ActiveByteSecs   float64 `json:"activeByteSecs"`
	RetainedByteSecs float64 `json:"retainedByteSecs"`
}

// CoordinatorOutput is the final result of CoordinatorWorkflow.
// TotalPages is set once the S3 walk completes. PagesAnalyzed /
// FilesAnalyzed / WorkflowsAnalyzed are accumulated incrementally as page
// child-workflows complete (best-effort; failed pages are excluded).
// EstimatedCostUSD is computed at the end using the accumulated totals.
type CoordinatorOutput struct {
	TotalPages        int     `json:"totalPages"`
	PagesAnalyzed     int     `json:"pagesAnalyzed"`
	FilesAnalyzed     int     `json:"filesAnalyzed"`
	WorkflowsAnalyzed int     `json:"workflowsAnalyzed"`
	BillableActions   int64   `json:"billableActions"`
	ActiveByteSecs    float64 `json:"activeByteSecs"`
	RetainedByteSecs  float64 `json:"retainedByteSecs"`
	EstimatedCostUSD  float64 `json:"estimatedCostUSD"`
}

// ── Table reader types ────────────────────────────────────────────────────────

// ReadDayTableInput is the input to ReadDayTableWorkflow. StartDate and EndDate
// are inclusive bounds in "YYYY-MM-DD" format filtering by billing day; all
// other fields are optional additional filters.
type ReadDayTableInput struct {
	StartDate    string `json:"startDate,omitempty"`
	EndDate      string `json:"endDate,omitempty"`
	Namespace    string `json:"namespace,omitempty"`
	WorkflowType string `json:"workflowType,omitempty"`
	CustomerType string `json:"customerType,omitempty"`
}

// ReadMonthTableInput is the input to ReadMonthTableWorkflow. StartMonth and
// EndMonth are inclusive bounds in "YYYY-MM" format; all other fields are
// optional additional filters.
type ReadMonthTableInput struct {
	StartMonth   string `json:"startMonth,omitempty"`
	EndMonth     string `json:"endMonth,omitempty"`
	Namespace    string `json:"namespace,omitempty"`
	WorkflowType string `json:"workflowType,omitempty"`
	CustomerType string `json:"customerType,omitempty"`
}

// DaySummaryRow is one row from the wf_by_day view: aggregated metrics for a
// specific (billing day, namespace, workflowType, customerType) combination.
type DaySummaryRow struct {
	BillingDay            string  `json:"billingDay"`
	Namespace             string  `json:"namespace"`
	WorkflowType          string  `json:"workflowType"`
	CustomerType          string  `json:"customerType"`
	TotalWorkflows        int64   `json:"totalWorkflows"`
	TotalBillableActions  int64   `json:"totalBillableActions"`
	TotalActiveByteSecs   float64 `json:"totalActiveByteSecs"`
	TotalRetainedByteSecs float64 `json:"totalRetainedByteSecs"`
}

// MonthSummaryRow is one row from the wf_by_month view: aggregated metrics for
// a specific (month, namespace, workflowType, customerType) combination.
type MonthSummaryRow struct {
	Month                 string  `json:"month"`
	Namespace             string  `json:"namespace"`
	WorkflowType          string  `json:"workflowType"`
	CustomerType          string  `json:"customerType"`
	TotalWorkflows        int64   `json:"totalWorkflows"`
	TotalBillableActions  int64   `json:"totalBillableActions"`
	TotalActiveByteSecs   float64 `json:"totalActiveByteSecs"`
	TotalRetainedByteSecs float64 `json:"totalRetainedByteSecs"`
}

// AggregateTotals is the sum of all rows returned by a table-reader workflow.
type AggregateTotals struct {
	TotalWorkflows        int64   `json:"totalWorkflows"`
	TotalBillableActions  int64   `json:"totalBillableActions"`
	TotalActiveByteSecs   float64 `json:"totalActiveByteSecs"`
	TotalRetainedByteSecs float64 `json:"totalRetainedByteSecs"`
}

// ReadDayTableResult is the output of ReadDayTableWorkflow.
// CSV contains the same rows formatted as comma-separated values (header
// included); extract it with: temporal workflow execute ... | jq -r '.csv'
type ReadDayTableResult struct {
	Rows   []DaySummaryRow `json:"rows"`
	Totals AggregateTotals `json:"totals"`
	CSV    string          `json:"csv"`
}

// ReadMonthTableResult is the output of ReadMonthTableWorkflow.
// CSV contains the same rows formatted as comma-separated values (header
// included); extract it with: temporal workflow execute ... | jq -r '.csv'
type ReadMonthTableResult struct {
	Rows   []MonthSummaryRow `json:"rows"`
	Totals AggregateTotals   `json:"totals"`
	CSV    string            `json:"csv"`
}
