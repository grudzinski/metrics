package metrics

import (
	"log/slog"
	"net/http"
	"time"
)

// Conf is the configuration of Metrics.
type Conf struct {
	Endpoint        string        // optional, the InfluxDB line protocol write URL; empty sends nothing and drops every flush
	HttpClient      *http.Client  // optional, default http.DefaultClient
	Logger          *slog.Logger  // optional, default discards
	GlobalTags      []Tag         // optional, written on every line before the metric's own tags
	FlushInterval   time.Duration // optional, default 1 minute; flushes are aligned to its wall-clock multiples
	FlushTimeout    time.Duration // optional, default 30 seconds; must be less than FlushInterval
	DisableGzipBody bool          // optional

	// MaxRetries is the number of extra POST attempts after the first one fails on a transient
	// error (transport failure, HTTP 5xx or 429). Default 0, no retry. Other 4xx are never retried.
	// Retries share the flush's FlushTimeout.
	MaxRetries int // optional
	// RetryBackoff is the delay before the first retry. 0 retries at once.
	RetryBackoff time.Duration // optional
	// RetryBackoffMultiplier grows the delay of each next retry: RetryBackoff *
	// RetryBackoffMultiplier^n. Default 1, a constant delay; 2 doubles it.
	RetryBackoffMultiplier float64 // optional

	// SelfMetrics makes Metrics report its own delivery, under the same GlobalTags:
	//
	//	metrics_flush          count, tag status=ok|failed
	//	metrics_flush_series   sum of the series in the body, tag status=ok|failed
	//	metrics_flush_ms       count, sum, avg, min, max of the flush duration, tag status=ok|failed
	//	metrics_flush_attempt  count per POST, tags result=ok|transient|permanent and statusCode
	//
	// They describe a flush in the body of the next one, so if every flush fails they never
	// arrive; that case stays the log's.
	SelfMetrics bool // optional
}
