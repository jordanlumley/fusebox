package obs

import (
	"fmt"
	"math"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"sync"
)

// DefaultOverheadBuckets provides sub-millisecond to multi-millisecond histogram buckets (ms).
var DefaultOverheadBuckets = []float64{0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0, 50.0, 250.0}

type metricKind string

const (
	kindCounter   metricKind = "counter"
	kindGauge     metricKind = "gauge"
	kindHistogram metricKind = "histogram"
)

type histogramData struct {
	buckets []float64
	counts  []uint64 // len == len(buckets); cumulative computed during Render
	sum     float64
	count   uint64
}

type metricFamily struct {
	kind       metricKind
	counters   map[string]float64
	gauges     map[string]float64
	histograms map[string]*histogramData
}

// Registry is a lightweight, thread-safe, zero-dependency Prometheus text (0.0.4) registry.
type Registry struct {
	mu       sync.RWMutex
	families map[string]*metricFamily
}

// NewRegistry creates an empty Prometheus metric registry.
func NewRegistry() *Registry {
	return &Registry{
		families: make(map[string]*metricFamily),
	}
}

// IncCounter increments a labeled counter by delta (must be >= 0).
func (r *Registry) IncCounter(name string, labels map[string]string, delta float64) {
	if r == nil || name == "" || delta < 0 {
		return
	}
	key := formatLabels(labels)
	r.mu.Lock()
	fam := r.ensureFamilyLocked(name, kindCounter)
	fam.counters[key] += delta
	r.mu.Unlock()
}

// SetGauge sets a labeled gauge to val.
func (r *Registry) SetGauge(name string, labels map[string]string, val float64) {
	if r == nil || name == "" {
		return
	}
	key := formatLabels(labels)
	r.mu.Lock()
	fam := r.ensureFamilyLocked(name, kindGauge)
	fam.gauges[key] = val
	r.mu.Unlock()
}

// ObserveHistogram records a sample into a labeled histogram with the given upper bounds.
func (r *Registry) ObserveHistogram(name string, labels map[string]string, val float64, buckets []float64) {
	if r == nil || name == "" {
		return
	}
	if len(buckets) == 0 {
		buckets = DefaultOverheadBuckets
	}
	key := formatLabels(labels)

	r.mu.Lock()
	fam := r.ensureFamilyLocked(name, kindHistogram)
	h, ok := fam.histograms[key]
	if !ok {
		bCopy := make([]float64, len(buckets))
		copy(bCopy, buckets)
		sort.Float64s(bCopy)
		h = &histogramData{
			buckets: bCopy,
			counts:  make([]uint64, len(bCopy)),
		}
		fam.histograms[key] = h
	}
	for i, upper := range h.buckets {
		if val <= upper {
			h.counts[i]++
		}
	}
	h.sum += val
	h.count++
	r.mu.Unlock()
}

func (r *Registry) ensureFamilyLocked(name string, kind metricKind) *metricFamily {
	fam, ok := r.families[name]
	if !ok {
		fam = &metricFamily{
			kind:       kind,
			counters:   make(map[string]float64),
			gauges:     make(map[string]float64),
			histograms: make(map[string]*histogramData),
		}
		r.families[name] = fam
	}
	return fam
}

// Render returns deterministic, sorted Prometheus 0.0.4 exposition text.
func (r *Registry) Render() string {
	if r == nil {
		return ""
	}
	r.mu.RLock()
	defer r.mu.RUnlock()

	names := make([]string, 0, len(r.families))
	for name := range r.families {
		names = append(names, name)
	}
	sort.Strings(names)

	var b strings.Builder
	for _, name := range names {
		fam := r.families[name]
		fmt.Fprintf(&b, "# TYPE %s %s\n", name, fam.kind)
		switch fam.kind {
		case kindCounter:
			keys := sortedKeysFloat(fam.counters)
			for _, lbl := range keys {
				fmt.Fprintf(&b, "%s%s %s\n", name, lbl, formatFloat(fam.counters[lbl]))
			}
		case kindGauge:
			keys := sortedKeysFloat(fam.gauges)
			for _, lbl := range keys {
				fmt.Fprintf(&b, "%s%s %s\n", name, lbl, formatFloat(fam.gauges[lbl]))
			}
		case kindHistogram:
			keys := make([]string, 0, len(fam.histograms))
			for k := range fam.histograms {
				keys = append(keys, k)
			}
			sort.Strings(keys)
			for _, lbl := range keys {
				h := fam.histograms[lbl]
				for i, upper := range h.buckets {
					bLbl := appendLabel(lbl, "le", formatFloat(upper))
					fmt.Fprintf(&b, "%s_bucket%s %d\n", name, bLbl, h.counts[i])
				}
				infLbl := appendLabel(lbl, "le", "+Inf")
				fmt.Fprintf(&b, "%s_bucket%s %d\n", name, infLbl, h.count)
				fmt.Fprintf(&b, "%s_sum%s %s\n", name, lbl, formatFloat(h.sum))
				fmt.Fprintf(&b, "%s_count%s %d\n", name, lbl, h.count)
			}
		}
	}
	return b.String()
}

// Handler serves the Prometheus 0.0.4 text exposition endpoint (/metrics).
func (r *Registry) Handler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(r.Render()))
	})
}

func formatLabels(labels map[string]string) string {
	if len(labels) == 0 {
		return ""
	}
	keys := make([]string, 0, len(labels))
	for k := range labels {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	var b strings.Builder
	b.WriteByte('{')
	for i, k := range keys {
		if i > 0 {
			b.WriteByte(',')
		}
		b.WriteString(k)
		b.WriteString(`="`)
		b.WriteString(escapeLabelVal(labels[k]))
		b.WriteByte('"')
	}
	b.WriteByte('}')
	return b.String()
}

func appendLabel(existing, k, v string) string {
	pair := fmt.Sprintf(`%s="%s"`, k, escapeLabelVal(v))
	if existing == "" {
		return "{" + pair + "}"
	}
	return existing[:len(existing)-1] + "," + pair + "}"
}

func escapeLabelVal(v string) string {
	v = strings.ReplaceAll(v, `\`, `\\`)
	v = strings.ReplaceAll(v, "\n", `\n`)
	v = strings.ReplaceAll(v, `"`, `\"`)
	return v
}

func sortedKeysFloat(m map[string]float64) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}

func formatFloat(v float64) string {
	if math.IsNaN(v) {
		return "NaN"
	}
	if math.IsInf(v, 1) {
		return "+Inf"
	}
	if math.IsInf(v, -1) {
		return "-Inf"
	}
	return strconv.FormatFloat(v, 'f', -1, 64)
}
