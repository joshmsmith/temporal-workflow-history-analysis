package activities

import (
	"context"
	"fmt"
	"io"
	"strings"
	"time"

	"fleet-analyzer/analysis"
	"fleet-analyzer/model"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	enumspb "go.temporal.io/api/enums/v1"
	exp "go.temporal.io/api/export/v1"
	historypb "go.temporal.io/api/history/v1"
	"go.temporal.io/sdk/activity"
	"google.golang.org/protobuf/proto"
)

// AnalyzeExportFile downloads one S3 export file, runs analysis.AnalyzeWorkflow
// against every closed workflow it contains, and upserts one row per
// (workflow execution, billing day) into the wf_analysis_by_day PostgreSQL
// table. Retrying is safe — the upsert overwrites existing rows on
// (wf_id, wf_run_id, billing_day) conflict.
// From https://docs.temporal.io/cloud/export#monitor, the S3 key format is:
//
//	temporal-workflow-history/export/<Namespace>/YYYY/MM/DD/HH/MM/<file>
func (a *Activities) AnalyzeExportFile(ctx context.Context, input model.AnalyzeFileInput) (*model.AnalyzeFileOutput, error) {
	logger := activity.GetLogger(ctx)
	namespace := extractNamespace(input.S3Key)
	dateLoaded := time.Now().UTC().Format("2006-01-02")

	resp, err := a.S3Client.GetObject(ctx, &s3.GetObjectInput{
		Bucket: aws.String(a.Bucket),
		Key:    aws.String(input.S3Key),
	})
	if err != nil {
		return nil, fmt.Errorf("get object %s: %w", input.S3Key, err)
	}
	defer resp.Body.Close()

	data, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, fmt.Errorf("read body %s: %w", input.S3Key, err)
	}
	activity.RecordHeartbeat(ctx, fmt.Sprintf("downloaded %d bytes", len(data)))

	var executions exp.WorkflowExecutions
	if err := proto.Unmarshal(data, &executions); err != nil {
		return nil, fmt.Errorf("unmarshal %s: %w", input.S3Key, err)
	}
	activity.RecordHeartbeat(ctx, fmt.Sprintf("unmarshalled %d executions", len(executions.Items)))

	logger.Info("analyzing file", "key", input.S3Key, "executions", len(executions.Items), "namespace", namespace)

	// Column slices for the bulk UNNEST upsert — one entry per (workflow, billing day).
	var (
		wfIDs, wfRunIDs                       []string
		billingDays                           []string
		namespaces, customerTypes, workflowTypes  []string
		wfStartDates, wfEndDates, dateLoadeds []string
		billableActions                       []int64
		activeByteSecs, retainedByteSecs      []float64
	)
	seen := make(map[string]struct{})
	var analyzed, skipped int
	var totalActions int64
	var totalActiveByteSecs, totalRetainedByteSecs float64

	for i, item := range executions.Items {
		if item.History == nil || len(item.History.Events) < 2 {
			skipped++
			continue
		}
		// Export is closed-only by design, but guard defensively.
		if !isTerminalWorkflow(item.History.Events) {
			skipped++
			continue
		}
		if i%10 == 0 {
			activity.RecordHeartbeat(ctx, fmt.Sprintf("%d/%d", i, len(executions.Items)))
		}

		wfID, wfRunID := analysis.GetWorkflowExecutionID(item.History.Events)
		if wfID == "" || wfRunID == "" {
			skipped++
			continue
		}
		dedupeKey := wfID + "/" + wfRunID
		if _, dup := seen[dedupeKey]; dup {
			skipped++
			continue
		}
		seen[dedupeKey] = struct{}{}

		m := analysis.AnalyzeWorkflow(item.History)
		if len(m) == 0 {
			skipped++
			continue
		}
		customerType := m[0].CustomerType
		if customerType == "" {
			customerType = analysis.UnknownCustomerType
		}

		for _, d := range m {
			wfIDs = append(wfIDs, wfID)
			wfRunIDs = append(wfRunIDs, wfRunID)
			billingDays = append(billingDays, d.BillingDay.UTC().Format("2006-01-02"))
			namespaces = append(namespaces, namespace)
			customerTypes = append(customerTypes, customerType)
			workflowTypes = append(workflowTypes, d.WorkflowType)
			wfStartDates = append(wfStartDates, d.WfStartDate.UTC().Format("2006-01-02"))
			wfEndDates = append(wfEndDates, d.WfEndDate.UTC().Format("2006-01-02"))
			dateLoadeds = append(dateLoadeds, dateLoaded)
			billableActions = append(billableActions, int64(d.BillableActions))
			activeByteSecs = append(activeByteSecs, d.ActiveByteSecs)
			retainedByteSecs = append(retainedByteSecs, d.RetainedByteSecs)

			totalActions += int64(d.BillableActions)
			totalActiveByteSecs += d.ActiveByteSecs
			totalRetainedByteSecs += d.RetainedByteSecs
		}
		analyzed++
	}

	if analyzed > 0 {
		activity.RecordHeartbeat(ctx, fmt.Sprintf("writing %d rows to postgres", len(wfIDs)))
		_, err = a.PGPool.Exec(ctx, `
			INSERT INTO wf_analysis_by_day (
				wf_id, wf_run_id, billing_day,
				namespace, customertype, workflow_type,
				wf_start_date, wf_end_date, date_loaded,
				billable_actions, active_byte_secs, retained_byte_secs
			)
			SELECT * FROM UNNEST(
				$1::text[], $2::text[], $3::text[]::date[],
				$4::text[], $5::text[], $6::text[],
				$7::text[]::date[], $8::text[]::date[], $9::text[]::date[],
				$10::bigint[], $11::float8[], $12::float8[]
			) AS t(
				wf_id, wf_run_id, billing_day,
				namespace, customertype, workflow_type,
				wf_start_date, wf_end_date, date_loaded,
				billable_actions, active_byte_secs, retained_byte_secs
			)
			ON CONFLICT (wf_id, wf_run_id, billing_day) DO UPDATE SET
				namespace          = EXCLUDED.namespace,
				customertype       = EXCLUDED.customertype,
				workflow_type      = EXCLUDED.workflow_type,
				wf_start_date      = EXCLUDED.wf_start_date,
				wf_end_date        = EXCLUDED.wf_end_date,
				date_loaded        = EXCLUDED.date_loaded,
				billable_actions   = EXCLUDED.billable_actions,
				active_byte_secs   = EXCLUDED.active_byte_secs,
				retained_byte_secs = EXCLUDED.retained_byte_secs
		`,
			wfIDs, wfRunIDs, billingDays,
			namespaces, customerTypes, workflowTypes,
			wfStartDates, wfEndDates, dateLoadeds,
			billableActions, activeByteSecs, retainedByteSecs,
		)
		if err != nil {
			return nil, fmt.Errorf("bulk upsert for %s: %w", input.S3Key, err)
		}
	}

	logger.Info("file complete", "key", input.S3Key, "analyzed", analyzed, "skipped", skipped)
	return &model.AnalyzeFileOutput{
		WorkflowsAnalyzed: analyzed,
		BillableActions:   totalActions,
		ActiveByteSecs:    totalActiveByteSecs,
		RetainedByteSecs:  totalRetainedByteSecs,
	}, nil
}

// extractNamespace parses the Temporal Cloud export S3 key format:
//
//	temporal-workflow-history/export/<Namespace>/YYYY/MM/DD/HH/MM/<file>
//
// and returns the Namespace segment (index 2). Returns "unknown" if the key
// does not have the expected structure.
func extractNamespace(s3Key string) string {
	parts := strings.SplitN(s3Key, "/", 4)
	if len(parts) >= 3 {
		return parts[2]
	}
	return "unknown"
}

// isTerminalWorkflow returns true when the last event in the history is a
// terminal event type (completed, failed, timed out, cancelled, terminated,
// or continued-as-new). Temporal Cloud export *should* only contain closed
// workflows, and maybe this is a bit paranoid, but i wanted to be sure.
func isTerminalWorkflow(events []*historypb.HistoryEvent) bool {
	if len(events) == 0 {
		return false
	}
	switch events[len(events)-1].GetEventType() {
	case enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_COMPLETED,
		enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_FAILED,
		enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_TIMED_OUT,
		enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_CANCELED,
		enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_TERMINATED,
		enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_CONTINUED_AS_NEW:
		return true
	}
	return false
}
