package loadgen

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"time"
)

// Series is one parsed Prometheus text-format sample set, keyed by the full
// series name including labels, e.g. `fluxgate_requests_total{code="200"}`.
type Series map[string]float64

// ParseMetrics parses the Prometheus text exposition format (comments and
// timestamps ignored).
func ParseMetrics(r io.Reader) (Series, error) {
	out := Series{}
	sc := bufio.NewScanner(r)
	sc.Buffer(make([]byte, 64<<10), 4<<20)
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if line == "" || line[0] == '#' {
			continue
		}
		// The value is the last (or second to last, with a timestamp) field;
		// label values may contain spaces, so split after the closing brace.
		end := strings.LastIndexByte(line, '}')
		rest := line
		key := ""
		if end >= 0 {
			key, rest = line[:end+1], line[end+1:]
		} else if i := strings.IndexByte(line, ' '); i > 0 {
			key, rest = line[:i], line[i:]
		} else {
			continue
		}
		f := strings.Fields(rest)
		if len(f) == 0 {
			continue
		}
		v, err := strconv.ParseFloat(f[0], 64)
		if err != nil {
			continue
		}
		out[key] = v
	}
	return out, sc.Err()
}

// Get returns an exact series value (key includes labels if any).
func (s Series) Get(key string) float64 { return s[key] }

// Sum adds every series whose metric name is exactly name (any labels).
func (s Series) Sum(name string) float64 {
	var t float64
	for k, v := range s {
		if k == name || strings.HasPrefix(k, name+"{") {
			t += v
		}
	}
	return t
}

// HistQuantile estimates quantile q from the cumulative `<name>_bucket`
// series (upper-bound estimate, summed over any other labels).
func (s Series) HistQuantile(name string, q float64) float64 {
	type bkt struct{ le, c float64 }
	agg := map[float64]float64{}
	prefix := name + "_bucket{"
	for k, v := range s {
		if !strings.HasPrefix(k, prefix) {
			continue
		}
		i := strings.Index(k, `le="`)
		if i < 0 {
			continue
		}
		le := k[i+4:]
		le = le[:strings.IndexByte(le, '"')]
		var f float64
		if le == "+Inf" {
			f = math.Inf(1)
		} else if p, err := strconv.ParseFloat(le, 64); err == nil {
			f = p
		} else {
			continue
		}
		agg[f] += v
	}
	bs := make([]bkt, 0, len(agg))
	for le, c := range agg {
		bs = append(bs, bkt{le, c})
	}
	sort.Slice(bs, func(i, j int) bool { return bs[i].le < bs[j].le })
	if len(bs) == 0 || bs[len(bs)-1].c == 0 {
		return 0
	}
	target := q * bs[len(bs)-1].c
	for _, b := range bs {
		if b.c >= target {
			if math.IsInf(b.le, 1) && len(bs) > 1 {
				return bs[len(bs)-2].le
			}
			return b.le
		}
	}
	return 0
}

func httpGet(ctx context.Context, c *http.Client, url string) ([]byte, error) {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return nil, err
	}
	resp, err := c.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	b, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode != 200 {
		return nil, fmt.Errorf("GET %s: status %d", url, resp.StatusCode)
	}
	return b, nil
}

// Scrape fetches and parses a /metrics endpoint.
func Scrape(ctx context.Context, c *http.Client, url string) (Series, error) {
	b, err := httpGet(ctx, c, url)
	if err != nil {
		return nil, err
	}
	return ParseMetrics(strings.NewReader(string(b)))
}

// MockStats is the mock-upstream /stats payload.
type MockStats map[string]int64

// ScrapeMock fetches a mock-upstream /stats endpoint.
func ScrapeMock(ctx context.Context, c *http.Client, url string) (MockStats, error) {
	b, err := httpGet(ctx, c, url)
	if err != nil {
		return nil, err
	}
	var m MockStats
	return m, json.Unmarshal(b, &m)
}
