package analysis

import (
	"go.temporal.io/api/history/v1"
)

// GetWorkflowExecutionID extracts the workflow ID and original execution run ID
// from the WorkflowExecutionStarted event. Together these uniquely identify a
// workflow execution across export files.
func GetWorkflowExecutionID(events []*history.HistoryEvent) (workflowID, runID string) {
	if len(events) == 0 {
		return "", ""
	}
	attr, ok := events[0].Attributes.(*history.HistoryEvent_WorkflowExecutionStartedEventAttributes)
	if !ok {
		return "", ""
	}
	sa := attr.WorkflowExecutionStartedEventAttributes
	return sa.WorkflowId, sa.OriginalExecutionRunId
}

// GetWorkflowType extracts the workflow type name from the first event.
func GetWorkflowType(events []*history.HistoryEvent) string {
	if len(events) == 0 {
		return ""
	}
	if attr, ok := events[0].Attributes.(*history.HistoryEvent_WorkflowExecutionStartedEventAttributes); ok {
		if attr.WorkflowExecutionStartedEventAttributes.WorkflowType != nil {
			return attr.WorkflowExecutionStartedEventAttributes.WorkflowType.Name
		}
	}
	return ""
}

// GetSearchAttribute extracts a string-valued search attribute from the
// WorkflowExecutionStarted event. Returns empty string if not found.
// Search attribute payloads are JSON-encoded; for keyword/text types the
// data is a JSON string like `"some-value"` — we strip the wrapping quotes.
func GetSearchAttribute(events []*history.HistoryEvent, key string) string {
	if len(events) == 0 {
		return ""
	}
	attr, ok := events[0].Attributes.(*history.HistoryEvent_WorkflowExecutionStartedEventAttributes)
	if !ok {
		return ""
	}
	sa := attr.WorkflowExecutionStartedEventAttributes.GetSearchAttributes()
	if sa == nil {
		return ""
	}
	payload, ok := sa.IndexedFields[key]
	if !ok || payload == nil || len(payload.Data) == 0 {
		return ""
	}
	s := string(payload.Data)
	if len(s) >= 2 && s[0] == '"' && s[len(s)-1] == '"' {
		s = s[1 : len(s)-1]
	}
	return s
}
