package analysis

import (
	"bytes"
	"encoding/gob"
	"fmt"

	"github.com/caio/go-tdigest/v4"
)

// MetricNames is the canonical order of per-billing-day metrics we track for
// distribution stats. Used as keys in every DigestSet.
var MetricNames = []string{"active", "retained"}

// TDigestCompression controls the centroid count of every t-digest in a
// DigestSet. At 100 the size is ~3 KB per metric and tail error is ~1-3%;
// raise for tighter tails (more bytes), lower for cheaper storage.
const TDigestCompression = 100

// DigestSet holds one t-digest per metric for approximate percentiles plus
// an exact sum and count per metric for an exact mean (the t-digest's own
// mean drifts under compression). One DigestSet covers either an entire
// file's workflows or one workflow type within a file.
type DigestSet struct {
	digests map[string]*tdigest.TDigest
	sums    map[string]float64
	counts  map[string]uint64
}

func NewDigestSet() (*DigestSet, error) {
	ds := &DigestSet{
		digests: make(map[string]*tdigest.TDigest, len(MetricNames)),
		sums:    make(map[string]float64, len(MetricNames)),
		counts:  make(map[string]uint64, len(MetricNames)),
	}
	for _, name := range MetricNames {
		td, err := tdigest.New(tdigest.Compression(TDigestCompression))
		if err != nil {
			return nil, fmt.Errorf("new tdigest %q: %w", name, err)
		}
		ds.digests[name] = td
	}
	return ds, nil
}

// Add records one observation for the named metric. Caller must ensure name
// is one of MetricNames.
func (ds *DigestSet) Add(metric string, v float64) error {
	td, ok := ds.digests[metric]
	if !ok {
		return fmt.Errorf("unknown metric %q", metric)
	}
	if err := td.Add(v); err != nil {
		return err
	}
	ds.sums[metric] += v
	ds.counts[metric]++
	return nil
}

// Record adds one billing-day's metrics across every tracked dimension at once.
func (ds *DigestSet) Record(m WorkflowDayMetrics) error {
	for metric, v := range map[string]float64{
		"active":   m.ActiveByteSecs,
		"retained": m.RetainedByteSecs,
	} {
		if err := ds.Add(metric, v); err != nil {
			return err
		}
	}
	return nil
}

// Merge folds other into ds. Both must have been built with the same metric
// set (always true when constructed via NewDigestSet).
func (ds *DigestSet) Merge(other *DigestSet) error {
	for _, name := range MetricNames {
		if err := ds.digests[name].Merge(other.digests[name]); err != nil {
			return fmt.Errorf("merge %q: %w", name, err)
		}
		ds.sums[name] += other.sums[name]
		ds.counts[name] += other.counts[name]
	}
	return nil
}

// DistStats are the five summary numbers SUMMARY/TYPE# rows store for each
// metric. Mean is exact (sum/count); the rest come from the t-digest.
type DistStats struct {
	Mean, Median, P50, P90, P99 float64
}

func (ds *DigestSet) Stats(metric string) DistStats {
	n := ds.counts[metric]
	if n == 0 {
		return DistStats{}
	}
	td := ds.digests[metric]
	// t-digest's quantile is rank-based interpolation, so Median and P50 are
	// identical under this representation. Both columns are kept on the row
	// for SUMMARY schema continuity with the pre-digest layout.
	q50 := td.Quantile(0.5)
	return DistStats{
		Mean:   ds.sums[metric] / float64(n),
		Median: q50,
		P50:    q50,
		P90:    td.Quantile(0.9),
		P99:    td.Quantile(0.99),
	}
}

// wireDigest is the on-wire shape for one metric inside MarshalBinary.
type wireDigest struct {
	Bytes []byte
	Sum   float64
	Count uint64
}

// MarshalBinary serializes the whole set as a single blob suitable for a
// DDB Binary attribute. Gob is used for the outer envelope so a future
// metric addition is a one-line schema bump.
func (ds *DigestSet) MarshalBinary() ([]byte, error) {
	wire := make(map[string]wireDigest, len(MetricNames))
	for _, name := range MetricNames {
		b := ds.digests[name].ToBytes(nil)
		wire[name] = wireDigest{Bytes: b, Sum: ds.sums[name], Count: ds.counts[name]}
	}
	var buf bytes.Buffer
	if err := gob.NewEncoder(&buf).Encode(wire); err != nil {
		return nil, fmt.Errorf("gob encode: %w", err)
	}
	return buf.Bytes(), nil
}

// UnmarshalDigestSet is the inverse of MarshalBinary.
func UnmarshalDigestSet(b []byte) (*DigestSet, error) {
	var wire map[string]wireDigest
	if err := gob.NewDecoder(bytes.NewReader(b)).Decode(&wire); err != nil {
		return nil, fmt.Errorf("gob decode: %w", err)
	}
	ds := &DigestSet{
		digests: make(map[string]*tdigest.TDigest, len(MetricNames)),
		sums:    make(map[string]float64, len(MetricNames)),
		counts:  make(map[string]uint64, len(MetricNames)),
	}
	for _, name := range MetricNames {
		w, ok := wire[name]
		if !ok {
			return nil, fmt.Errorf("digest set missing metric %q", name)
		}
		td, err := tdigest.FromBytes(bytes.NewReader(w.Bytes), tdigest.Compression(TDigestCompression))
		if err != nil {
			return nil, fmt.Errorf("tdigest decode %q: %w", name, err)
		}
		ds.digests[name] = td
		ds.sums[name] = w.Sum
		ds.counts[name] = w.Count
	}
	return ds, nil
}
