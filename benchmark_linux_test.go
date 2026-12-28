package metrics

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"syscall"
	"testing"
	"time"
)

func BenchmarkAddParallel(b *testing.B) {
	client := newTestMetrics()
	shares := client.Metric("proxy_shares", Count|Sum|Avg|Min|Max|Last, "algorithm", "region")
	shares.Add(1, "algorithm", "scrypt", "region", "eu-1")
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			shares.Add(1, "algorithm", "scrypt", "region", "eu-1")
		}
	})
}

type tBenchmarkTransport struct {
	requests int
}

func (receiver *tBenchmarkTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	body := req.Body
	defer body.Close()
	size, err := io.Copy(io.Discard, body)
	if err != nil {
		return nil, fmt.Errorf("drain benchmark request: %w", err)
	}
	if size == 0 {
		return nil, io.ErrUnexpectedEOF
	}
	receiver.requests++
	return &http.Response{
		StatusCode: http.StatusNoContent,
		Body:       http.NoBody,
	}, nil
}

func processCPUTime(b *testing.B) time.Duration {
	b.Helper()
	var usage syscall.Rusage
	if err := syscall.Getrusage(syscall.RUSAGE_SELF, &usage); err != nil {
		b.Fatal(err)
	}
	user := usage.Utime.Nano()
	system := usage.Stime.Nano()
	return time.Duration(user + system)
}

func benchmarkBatches(b *testing.B, add func(value int64, route string), flush func()) {
	const reportsPerBatch = 100_000
	routes := [...]string{"/health", "/metrics", "/orders", "/quotes", "/status", "/users", "/limits", "/prices"}
	start := processCPUTime(b)
	for b.Loop() {
		for i := range reportsPerBatch {
			route := routes[i%len(routes)]
			add(int64(i), route)
		}
		flush()
	}
	end := processCPUTime(b)
	reports := float64(b.N) * reportsPerBatch
	b.ReportMetric(float64(end-start)/reports, "cpu-ns/report")
	b.ReportMetric(reportsPerBatch, "reports/op")
}

// BenchmarkCollectAndSendCPU measures CPU time for fixed batches of reports. The transport drains
// the compressed request body and returns HTTP 204 without a network connection.
func BenchmarkCollectAndSendCPU(b *testing.B) {
	b.Run("disabled", func(b *testing.B) {
		benchmarkBatches(b, func(int64, string) {}, func() {})
	})
	b.Run("enabled", func(b *testing.B) {
		var receiver tBenchmarkTransport
		client := New(&Conf{
			Endpoint: "http://vm.invalid/write",
			HttpClient: &http.Client{
				Transport: &receiver,
			},
		})
		latency := client.Metric("request_ms", Count|Sum|Avg|Min|Max|Last, "route")
		add := func(value int64, route string) {
			latency.Add(value, "route", route)
		}
		ctx := b.Context()
		benchmarkBatches(b, add, func() {
			flushCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
			defer cancel()
			timestamp := time.Now()
			if err := client.flush(flushCtx, timestamp); err != nil {
				b.Fatal(err)
			}
		})
		if receiver.requests != b.N {
			b.Fatalf("sent %d requests, want %d", receiver.requests, b.N)
		}
	})
}
