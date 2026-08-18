package activities

import (
	"context"
	"fmt"
	"strings"

	"fleet-analyzer/model"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"go.temporal.io/sdk/activity"
)

// ListS3Page returns one page of S3 object keys under the configured prefix,
// filtered to keys whose embedded date falls within the input's date range.
func (a *Activities) ListS3Page(ctx context.Context, input model.ListS3PageInput) (*model.ListS3PageOutput, error) {
	params := &s3.ListObjectsV2Input{
		Bucket: aws.String(a.Bucket),
		Prefix: aws.String(a.Prefix),
	}
	if input.ContinuationToken != "" {
		params.ContinuationToken = aws.String(input.ContinuationToken)
	}

	resp, err := a.S3Client.ListObjectsV2(ctx, params)
	if err != nil {
		return nil, fmt.Errorf("list objects: %w", err)
	}

	out := &model.ListS3PageOutput{}
	for _, obj := range resp.Contents {
		if obj.Key == nil || obj.Size == nil || *obj.Size == 0 {
			continue
		}
		if !keyInDateRange(*obj.Key, input.StartDate, input.EndDate, input.ReprocessAll) {
			continue
		}
		out.Keys = append(out.Keys, *obj.Key)
	}
	if resp.NextContinuationToken != nil {
		out.NextContinuationToken = *resp.NextContinuationToken
	}
	return out, nil
}

// ListAllS3PageTokens walks the entire S3 listing and returns one entry per
// page whose continuation token, when re-fetched by ListS3Page, will yield at
// least one key in the date range. The coordinator passes each token to a
// supervisor that refetches its own page — passing the actual ~1000-key lists
// would blow the 4 MB per-workflow-task gRPC payload limit.
func (a *Activities) ListAllS3PageTokens(ctx context.Context, input model.ListAllPagesInput) (*model.ListAllPagesOutput, error) {
	out := &model.ListAllPagesOutput{}
	var token string
	for {
		params := &s3.ListObjectsV2Input{
			Bucket: aws.String(a.Bucket),
			Prefix: aws.String(a.Prefix),
		}
		if token != "" {
			params.ContinuationToken = aws.String(token)
		}
		resp, err := a.S3Client.ListObjectsV2(ctx, params)
		if err != nil {
			return nil, fmt.Errorf("list objects (token=%q): %w", token, err)
		}

		var inRange int
		for _, obj := range resp.Contents {
			if obj.Key != nil && obj.Size != nil && *obj.Size > 0 &&
				keyInDateRange(*obj.Key, input.StartDate, input.EndDate, input.ReprocessAll) {
				inRange++
			}
		}
		if inRange > 0 {
			out.Pages = append(out.Pages, model.S3PageInfo{
				ContinuationToken: token,
				KeyCount:          inRange,
			})
			out.TotalFiles += inRange
		}

		activity.RecordHeartbeat(ctx, fmt.Sprintf("listed %d pages, %d files in range", len(out.Pages), out.TotalFiles))

		if resp.NextContinuationToken == nil {
			break
		}
		token = *resp.NextContinuationToken
	}
	return out, nil
}

// keyInDateRange reports whether the S3 key's embedded upload date falls
// within [startDate, endDate] (both inclusive, format "YYYY-MM-DD").
// Returns true unconditionally when reprocessAll is set or when the date
// cannot be extracted from the key path (safe fallback — include rather
// than silently drop).
//
// Expected key structure (Temporal Cloud export):
//
//	temporal-workflow-history/export/<namespace>/YYYY/MM/DD/HH/MM/<file>
func keyInDateRange(key, startDate, endDate string, reprocessAll bool) bool {
	if reprocessAll || (startDate == "" && endDate == "") {
		return true
	}
	date := extractDateFromKey(key)
	if date == "" {
		return true // can't parse — include rather than silently drop
	}
	if startDate != "" && date < startDate {
		return false
	}
	if endDate != "" && date > endDate {
		return false
	}
	return true
}

// extractDateFromKey parses the YYYY-MM-DD upload date from a Temporal Cloud
// export S3 key. Returns "" if the key does not match the expected structure.
//
// Key format: temporal-workflow-history/export/<namespace>/YYYY/MM/DD/...
// Parts after splitting on "/":  [0]=temporal-workflow-history [1]=export
//
//	[2]=<namespace> [3]=YYYY [4]=MM [5]=DD ...
func extractDateFromKey(key string) string {
	parts := strings.Split(key, "/")
	if len(parts) < 6 {
		return ""
	}
	y, m, d := parts[3], parts[4], parts[5]
	if len(y) != 4 || len(m) != 2 || len(d) != 2 {
		return ""
	}
	return y + "-" + m + "-" + d
}

