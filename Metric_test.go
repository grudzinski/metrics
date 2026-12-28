package metrics

import (
	"testing"
)

func newTestMetrics() *Metrics {
	conf := Conf{
		Endpoint: "http://vm.invalid/write",
		GlobalTags: []Tag{
			{Key: "host", Value: "proxy-1"},
		},
	}
	m := New(&conf)
	return m
}

func TestMetricPanicsOnUnwritableDeclaration(t *testing.T) {
	tests := []struct {
		name       string
		metric     string
		aggregates Aggregate
		keys       []string
	}{
		{name: "empty name", metric: "", aggregates: Count},
		{name: "newline in name", metric: "a\nb", aggregates: Count},
		{name: "leading underscore in name", metric: "_a", aggregates: Count},
		{name: "leading hash in name", metric: "#a", aggregates: Count},
		{name: "empty key", metric: "a", aggregates: Count, keys: []string{""}},
		{name: "newline in key", metric: "a", aggregates: Count, keys: []string{"k\n"}},
		{name: "leading underscore in key", metric: "a", aggregates: Count, keys: []string{"_k"}},
		{name: "repeated key", metric: "a", aggregates: Count, keys: []string{"k", "j", "k"}},
		{name: "key repeats a global tag key", metric: "a", aggregates: Count, keys: []string{"host"}},
		{name: "no aggregate", metric: "a", aggregates: 0},
		{name: "unknown aggregate", metric: "a", aggregates: Last << 1},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			m := newTestMetrics()
			checkPanics(t, func() {
				m.Metric(test.metric, test.aggregates, test.keys...)
			})
		})
	}
}

func TestMetricAcceptsHashInKey(t *testing.T) {
	m := newTestMetrics()
	m.Metric("a", Count, "#k")
}

func TestAddPanicsOnWrongKeys(t *testing.T) {
	tests := []struct {
		name  string
		pairs []string
	}{
		{name: "wrong key", pairs: []string{"algorithm", "scrypt", "zone", "eu-1"}},
		{name: "missing key", pairs: []string{"algorithm", "scrypt"}},
		{name: "extra key", pairs: []string{"algorithm", "scrypt", "region", "eu-1", "pool", "p"}},
		{name: "reordered keys", pairs: []string{"region", "eu-1", "algorithm", "scrypt"}},
		{name: "odd count", pairs: []string{"algorithm", "scrypt", "region"}},
		{name: "no pairs", pairs: nil},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			m := newTestMetrics()
			shares := m.Metric("proxy_shares", Count, "algorithm", "region")
			checkPanics(t, func() {
				shares.Add(1, test.pairs...)
			})
		})
	}
}

func TestAddAllocationsForExistingSeries(t *testing.T) {
	client := New(&Conf{})
	latency := client.Metric("request_ms", Count|Avg, "route")
	latency.Add(41, "route", "/health")
	allocations := testing.AllocsPerRun(1, func() {
		for range 1000 {
			latency.Add(43, "route", "/health")
		}
	})
	if allocations != 0 {
		t.Errorf("1000 reports to an existing series used %g allocations, want 0", allocations)
	}
}

func BenchmarkAdd(b *testing.B) {
	m := newTestMetrics()
	shares := m.Metric("proxy_shares", Count|Sum|Avg|Min|Max|Last, "algorithm", "region")
	shares.Add(1, "algorithm", "scrypt", "region", "eu-1")
	b.ReportAllocs()
	for b.Loop() {
		shares.Add(1, "algorithm", "scrypt", "region", "eu-1")
	}
}
