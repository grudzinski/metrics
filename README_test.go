package metrics

import (
	"context"
	"testing"
	"testing/synctest"
	"time"
)

func TestReadmeExample(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var transport tFakeTransport
		client := startMetrics(&transport, Conf{})
		latency := client.Metric("request_ms", Count|Avg, "route")
		latency.Add(41, "route", "/health")
		latency.Add(43, "route", "/health")
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		if err := client.Close(ctx); err != nil {
			t.Fatalf("Close: %v", err)
		}
		transport.checkBodies(t, []string{"request_ms,route=/health count=2i,avg=42 " + firstFlush})
	})
}
