// Command smoketest sizes the four storage scenarios — before, afterCompact,
// afterJSON (LA marker reencoding), afterBoth — against a single local Temporal
// export file. It mirrors the per-workflow loop in activities.AnalyzeExportFile
// but writes nothing: it prints a per-workflow table and an aggregate summary
// so the analysis pipeline can be eyeballed end-to-end without DynamoDB or S3.
package main

import (
	"flag"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"text/tabwriter"
	"time"

	"fleet-analyzer/analysis"
	"fleet-analyzer/model"

	exp "go.temporal.io/api/export/v1"
	"google.golang.org/protobuf/proto"
)

func main() {
	file := flag.String("file", "", "path to a single Temporal proto-binary export file")
	scan := flag.String("scan", "", "directory to scan; prints workflows/timers/LAs per file (mutually exclusive with -file)")
	rate := flag.Float64("rate", model.DefaultStorageRateGBHour, "storage rate in $/GB-hour")
	limit := flag.Int("limit", 0, "process at most N workflows (0 = all)")
	perWF := flag.Bool("verbose", false, "print one row per workflow")
	flag.Parse()

	switch {
	case *scan != "" && *file != "":
		fmt.Fprintln(os.Stderr, "smoketest: use -file or -scan, not both")
		os.Exit(2)
	case *scan != "":
		if err := scanDir(*scan); err != nil {
			fmt.Fprintf(os.Stderr, "scan: %v\n", err)
			os.Exit(1)
		}
		return
	case *file == "":
		fmt.Fprintln(os.Stderr, "usage: smoketest -file <path> [-rate 0.0195] [-limit 0] [-verbose]")
		fmt.Fprintln(os.Stderr, "       smoketest -scan <dir>")
		os.Exit(2)
	}

	execs, err := loadExport(*file)
	if err != nil {
		fmt.Fprintf(os.Stderr, "load: %v\n", err)
		os.Exit(1)
	}

	report := analyzeAll(execs, *limit, *perWF)
	report.print(os.Stdout, *file, *rate)
}

// scanDir walks dir and prints one row per export file: workflow count and
// total billable actions. Use this to quickly locate files with interesting
// data for downstream smoke-testing.
func scanDir(dir string) error {
	type row struct {
		path    string
		size    int64
		wfs     int
		actions int
	}
	var rows []row
	err := filepath.Walk(dir, func(p string, info os.FileInfo, err error) error {
		if err != nil || info.IsDir() {
			return nil
		}
		// Skip macOS metadata and obviously-non-export files.
		if strings.HasSuffix(info.Name(), ".DS_Store") || strings.HasPrefix(info.Name(), ".") {
			return nil
		}
		blob, ferr := os.ReadFile(p)
		if ferr != nil {
			return nil
		}
		var execs exp.WorkflowExecutions
		if err := proto.Unmarshal(blob, &execs); err != nil {
			return nil // not an export file
		}
		r := row{path: p, size: info.Size()}
		for _, item := range execs.Items {
			if item.History == nil {
				continue
			}
			r.wfs++
			if len(item.History.Events) >= 2 {
				days := analysis.AnalyzeWorkflow(item.History)
				for _, d := range days {
					r.actions += d.BillableActions
				}
			}
		}
		rows = append(rows, r)
		return nil
	})
	if err != nil {
		return err
	}
	sort.Slice(rows, func(i, j int) bool { return rows[i].actions > rows[j].actions })
	tw := tabwriter.NewWriter(os.Stdout, 0, 0, 3, ' ', 0)
	fmt.Fprintln(tw, "Actions\tWorkflows\tSize (MB)\tPath")
	for _, r := range rows {
		fmt.Fprintf(tw, "%d\t%d\t%.1f\t%s\n", r.actions, r.wfs, float64(r.size)/(1024*1024), r.path)
	}
	return tw.Flush()
}


func loadExport(path string) (*exp.WorkflowExecutions, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	data, err := io.ReadAll(f)
	if err != nil {
		return nil, err
	}
	var execs exp.WorkflowExecutions
	if err := proto.Unmarshal(data, &execs); err != nil {
		return nil, fmt.Errorf("proto unmarshal: %w", err)
	}
	return &execs, nil
}

// wfSummary holds per-workflow totals aggregated from []WorkflowDayMetrics.
type wfSummary struct {
	WorkflowType     string
	DurationSecs     float64
	BillableActions  int
	ActiveByteSecs   float64
	RetainedByteSecs float64
}

type report struct {
	results []wfSummary
	skipped int
}

func analyzeAll(execs *exp.WorkflowExecutions, limit int, verbose bool) *report {
	r := &report{}
	for i, item := range execs.Items {
		if limit > 0 && len(r.results) >= limit {
			break
		}
		if item.History == nil || len(item.History.Events) < 2 {
			r.skipped++
			continue
		}
		days := analysis.AnalyzeWorkflow(item.History)
		if len(days) == 0 {
			r.skipped++
			continue
		}
		var s wfSummary
		s.WorkflowType = days[0].WorkflowType
		s.DurationSecs = days[0].WfEndDate.Sub(days[0].WfStartDate).Seconds()
		for _, d := range days {
			s.BillableActions += d.BillableActions
			s.ActiveByteSecs += d.ActiveByteSecs
			s.RetainedByteSecs += d.RetainedByteSecs
		}
		r.results = append(r.results, s)
		if verbose {
			fmt.Printf("[%4d] %-40s  dur=%9.0fs  actions=%4d  active=%12.0f  retained=%12.0f\n",
				i, truncate(s.WorkflowType, 40), s.DurationSecs, s.BillableActions,
				s.ActiveByteSecs, s.RetainedByteSecs)
		}
	}
	return r
}

func (r *report) print(w io.Writer, path string, rate float64) {
	if len(r.results) == 0 {
		fmt.Fprintf(w, "no workflows processed (skipped=%d)\n", r.skipped)
		return
	}

	var sumDuration, sumActive, sumRetained float64
	var totalActions int
	pops := newPops(len(r.results))
	for _, x := range r.results {
		sumDuration += x.DurationSecs
		sumActive += x.ActiveByteSecs
		sumRetained += x.RetainedByteSecs
		totalActions += x.BillableActions
		pops.duration = append(pops.duration, x.DurationSecs)
		pops.active = append(pops.active, x.ActiveByteSecs)
		pops.retained = append(pops.retained, x.RetainedByteSecs)
		pops.actions = append(pops.actions, float64(x.BillableActions))
	}

	cost := func(byteSecs float64) float64 { return model.CostFor(byteSecs, rate) }

	fmt.Fprintf(w, "\n=== %s ===\n", path)
	fmt.Fprintf(w, "workflows=%d  skipped=%d  rate=$%.4f/GBh\n", len(r.results), r.skipped, rate)
	fmt.Fprintf(w, "billableActions=%d\n\n", totalActions)

	tw := tabwriter.NewWriter(w, 0, 0, 3, ' ', 0)
	fmt.Fprintln(tw, "Storage Type\tByteSecs\tCost ($)")
	fmt.Fprintf(tw, "Active\t%.0f\t$%.6f\n", sumActive, cost(sumActive))
	fmt.Fprintf(tw, "Retained\t%.0f\t$%.6f\n", sumRetained, cost(sumRetained))
	tw.Flush()

	fmt.Fprintf(w, "\nTotal workflow duration: %s\n", time.Duration(sumDuration*float64(time.Second)).Round(time.Second))

	fmt.Fprintln(w, "\nDistribution (per-workflow values)")
	dt := tabwriter.NewWriter(w, 0, 0, 3, ' ', 0)
	fmt.Fprintln(dt, "Metric\tMean\tMedian\tP50\tP90\tP99")
	printDist := func(name string, vs []float64, fmtv func(float64) string) {
		s := summarize(vs)
		fmt.Fprintf(dt, "%s\t%s\t%s\t%s\t%s\t%s\n",
			name, fmtv(s.mean), fmtv(s.median), fmtv(s.p50), fmtv(s.p90), fmtv(s.p99))
	}
	bytesStr := func(v float64) string { return fmt.Sprintf("%.0f", v) }
	countStr := func(v float64) string { return fmt.Sprintf("%.0f", v) }
	durStr := func(v float64) string {
		return time.Duration(v * float64(time.Second)).Round(time.Second).String()
	}
	printDist("duration", pops.duration, durStr)
	printDist("activeByteSecs", pops.active, bytesStr)
	printDist("retainedByteSecs", pops.retained, bytesStr)
	printDist("billableActions", pops.actions, countStr)
	dt.Flush()
}

type populations struct {
	duration, active, retained, actions []float64
}

func newPops(cap int) *populations {
	return &populations{
		duration: make([]float64, 0, cap),
		active:   make([]float64, 0, cap),
		retained: make([]float64, 0, cap),
		actions:  make([]float64, 0, cap),
	}
}

type distStats struct{ mean, median, p50, p90, p99 float64 }

func summarize(vs []float64) distStats {
	if len(vs) == 0 {
		return distStats{}
	}
	sort.Float64s(vs)
	var sum float64
	for _, v := range vs {
		sum += v
	}
	return distStats{
		mean:   sum / float64(len(vs)),
		median: medianOf(vs),
		p50:    nearestRank(vs, 50),
		p90:    nearestRank(vs, 90),
		p99:    nearestRank(vs, 99),
	}
}

func medianOf(sorted []float64) float64 {
	n := len(sorted)
	if n%2 == 1 {
		return sorted[n/2]
	}
	return (sorted[n/2-1] + sorted[n/2]) / 2
}

func nearestRank(sorted []float64, p float64) float64 {
	n := len(sorted)
	idx := int(math.Ceil(p/100*float64(n))) - 1
	if idx < 0 {
		idx = 0
	} else if idx >= n {
		idx = n - 1
	}
	return sorted[idx]
}

func truncate(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return s[:n-1] + "…"
}
