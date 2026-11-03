package metrics

import (
	"bufio"
	"compress/gzip"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"time"
)

// Metrics aggregates the values added to its metrics and sends them, once per Conf.FlushInterval,
// to an InfluxDB line protocol endpoint, one line per series.
//
// Lifecycle: New, then Start, then Add on the metrics, then Close, each once and in this order.
type Metrics struct {
	conf        Conf
	metricsLock sync.Mutex
	metrics     []*Metric

	flushMetric        *Metric
	flushSeriesMetric  *Metric
	flushMsMetric      *Metric
	flushAttemptMetric *Metric

	cancel  context.CancelFunc
	closeCh chan struct{}
	doneCh  chan struct{}
	closed  atomic.Bool
}

// Init initializes m with conf. It panics on a FlushTimeout not less than the FlushInterval, or a
// global tag key line protocol cannot write.
func (m *Metrics) Init(srcConf *Conf) {
	m.conf = *srcConf
	conf := &m.conf
	if conf.HttpClient == nil {
		conf.HttpClient = http.DefaultClient
	}
	if conf.Logger == nil {
		conf.Logger = slog.New(slog.DiscardHandler)
	}
	if conf.FlushInterval <= 0 {
		conf.FlushInterval = time.Minute
	}
	if conf.FlushTimeout <= 0 {
		conf.FlushTimeout = 30 * time.Second
	}
	if conf.FlushTimeout >= conf.FlushInterval {
		msg := fmt.Sprintf("metrics: conf FlushTimeout %v is not less than FlushInterval %v", conf.FlushTimeout, conf.FlushInterval)
		panic(msg)
	}
	if conf.MaxRetries < 0 {
		conf.MaxRetries = 0
	}
	if conf.RetryBackoffMultiplier <= 0 {
		conf.RetryBackoffMultiplier = 1
	}
	conf.GlobalTags = slices.Clone(conf.GlobalTags)
	for i, tag := range conf.GlobalTags {
		checkWritableName("global tag key", tag.Key)
		for _, prev := range conf.GlobalTags[:i] {
			if prev.Key == tag.Key {
				msg := fmt.Sprintf("metrics: global tag key %q is repeated", tag.Key)
				panic(msg)
			}
		}
	}
	m.closeCh = make(chan struct{})
	m.doneCh = make(chan struct{})
	if conf.SelfMetrics {
		m.flushMetric = m.Metric("metrics_flush", Count, "status")
		m.flushSeriesMetric = m.Metric("metrics_flush_series", Sum, "status")
		m.flushMsMetric = m.Metric("metrics_flush_ms", Count|Sum|Avg|Min|Max, "status")
		m.flushAttemptMetric = m.Metric("metrics_flush_attempt", Count, "result", "statusCode")
	}
}

// New returns Metrics initialized with conf, ready for Start. It panics where Init does.
func New(conf *Conf) *Metrics {
	m := new(Metrics)
	m.Init(conf)
	return m
}

// Metric declares a metric: its measurement name, the aggregates it keeps and its tag keys in the
// order Add takes them. It panics on what line protocol cannot write: an empty name or key, a
// newline in either, a name or key beginning with "_", a name beginning with "#"; and on no
// aggregate, an unknown aggregate, or a key repeated among the keys or the global tags.
func (m *Metrics) Metric(name string, aggregates Aggregate, tagKeys ...string) *Metric {
	checkWritableName("measurement", name)
	if name[0] == '#' {
		msg := fmt.Sprintf("metrics: measurement %q begins with #", name)
		panic(msg)
	}
	if aggregates == 0 {
		msg := fmt.Sprintf("metrics: measurement %q has no aggregate", name)
		panic(msg)
	}
	if aggregates&^(Count|Sum|Avg|Min|Max|Last) != 0 {
		msg := fmt.Sprintf("metrics: measurement %q has an unknown aggregate %#x", name, aggregates)
		panic(msg)
	}
	for i, key := range tagKeys {
		checkWritableName("tag key", key)
		isRepeated := slices.Contains(tagKeys[:i], key)
		if isRepeated {
			msg := fmt.Sprintf("metrics: measurement %q repeats tag key %q", name, key)
			panic(msg)
		}
		for _, tag := range m.conf.GlobalTags {
			if tag.Key == key {
				msg := fmt.Sprintf("metrics: measurement %q repeats global tag key %q", name, key)
				panic(msg)
			}
		}
	}
	keys := slices.Clone(tagKeys)
	metric := new(Metric)
	metric.init(name, aggregates, keys)
	m.metricsLock.Lock()
	defer m.metricsLock.Unlock()
	m.metrics = append(m.metrics, metric)
	return metric
}

// post returns statusCode 0 on a transport failure.
func (m *Metrics) post(ctx context.Context, body io.Reader) (int, error) {
	conf := &m.conf
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, conf.Endpoint, body)
	if err != nil {
		return 0, fmt.Errorf("error while NewRequestWithContext: %w", err)
	}
	if !conf.DisableGzipBody {
		req.Header.Set("Content-Encoding", "gzip")
	}
	res, err := conf.HttpClient.Do(req)
	if err != nil {
		return 0, fmt.Errorf("error while Do: %w", err)
	}
	resBody := res.Body
	defer m.closeDeferred(resBody)
	statusCode := res.StatusCode
	if statusCode == http.StatusNoContent {
		return statusCode, nil
	}
	if _, err := io.Copy(io.Discard, resBody); err != nil {
		conf.Logger.Warn(
			"metrics: drain response body failed",
			"err", err,
		)
	}
	return statusCode, fmt.Errorf("unexpected status code %d", statusCode)
}

func (m *Metrics) closeDeferred(closer io.Closer) {
	if err := closer.Close(); err != nil {
		m.conf.Logger.Warn(
			"metrics: close failed",
			"err", err,
		)
	}
}

func (m *Metrics) writeBody(w io.Writer, metrics []*Metric, seriesOfMetrics []map[uint64]*tSeries, timestamp []byte) error {
	conf := &m.conf
	bufWriter := bufio.NewWriter(w)
	var gzipWriter *gzip.Writer
	var writer io.Writer
	if conf.DisableGzipBody {
		writer = bufWriter
	} else {
		gzipWriter = gzip.NewWriter(bufWriter)
		writer = gzipWriter
	}
	line := make([]byte, 0, 256)
	for i, metric := range metrics {
		for _, series := range seriesOfMetrics[i] {
			line = metric.appendLine(line[:0], conf.GlobalTags, series, timestamp)
			if _, err := writer.Write(line); err != nil {
				return fmt.Errorf("error while Write: %w", err)
			}
		}
	}
	if gzipWriter != nil {
		if err := gzipWriter.Close(); err != nil {
			return fmt.Errorf("error while Close: %w", err)
		}
	}
	if err := bufWriter.Flush(); err != nil {
		return fmt.Errorf("error while Flush: %w", err)
	}
	return nil
}

// postStreaming writes the body straight into the POST through an io.Pipe, so memory stays bounded
// by the buffers whatever the number of series. Each attempt writes again from the same series. The
// POST's error wins over the pipe's, so a failed POST is not masked as "closed pipe".
func (m *Metrics) postStreaming(ctx context.Context, metrics []*Metric, seriesOfMetrics []map[uint64]*tSeries, timestamp []byte) (int, error) {
	type tPostResult struct {
		statusCode int
		err        error
	}
	pipeReader, pipeWriter := io.Pipe()
	resCh := make(chan tPostResult, 1)
	go func() {
		statusCode, err := m.post(ctx, pipeReader)
		pipeReader.CloseWithError(err)
		if err != nil {
			err = fmt.Errorf("error while post: %w", err)
		}
		resCh <- tPostResult{
			statusCode: statusCode,
			err:        err,
		}
	}()
	err := m.writeBody(pipeWriter, metrics, seriesOfMetrics, timestamp)
	pipeWriter.CloseWithError(err)
	res := <-resCh
	if res.err != nil {
		return res.statusCode, res.err
	}
	if err != nil {
		return 0, fmt.Errorf("error while writeBody: %w", err)
	}
	return res.statusCode, nil
}

func wait(ctx context.Context, delay time.Duration) error {
	if delay <= 0 {
		select {
		case <-ctx.Done():
			err := ctx.Err()
			return fmt.Errorf("error while wait: %w", err)
		default:
			return nil
		}
	}
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		err := ctx.Err()
		return fmt.Errorf("error while wait: %w", err)
	case <-timer.C:
		return nil
	}
}

// reportFlushAttempt counts a failure worth retrying apart from one that is not, so first attempts
// failing show on a dashboard even while the retries hide them.
func (m *Metrics) reportFlushAttempt(statusCode int, result string) {
	if !m.conf.SelfMetrics {
		return
	}
	statusCodeValue := strconv.Itoa(statusCode)
	m.flushAttemptMetric.Add(1, "result", result, "statusCode", statusCodeValue)
}

func (m *Metrics) send(ctx context.Context, metrics []*Metric, seriesOfMetrics []map[uint64]*tSeries, timestamp []byte) error {
	conf := &m.conf
	attempts := 1 + conf.MaxRetries
	delay := conf.RetryBackoff
	for attempt := 1; ; attempt++ {
		statusCode, err := m.postStreaming(ctx, metrics, seriesOfMetrics, timestamp)
		if err == nil {
			m.reportFlushAttempt(statusCode, "ok")
			return nil
		}
		conf.Logger.Warn(
			"metrics: post failed",
			"attempt", attempt,
			"attempts", attempts,
			"statusCode", statusCode,
			"err", err,
		)
		isRetryable := statusCode == 0 || statusCode == http.StatusTooManyRequests || statusCode >= http.StatusInternalServerError
		if !isRetryable {
			m.reportFlushAttempt(statusCode, "permanent")
			return fmt.Errorf("error while postStreaming: %w", err)
		}
		m.reportFlushAttempt(statusCode, "transient")
		if attempt == attempts {
			return fmt.Errorf("error while postStreaming: %w", err)
		}
		if err := wait(ctx, delay); err != nil {
			return fmt.Errorf("error while wait: %w", err)
		}
		delay = time.Duration(float64(delay) * conf.RetryBackoffMultiplier)
	}
}

// reportFlush counts the finished flush into the series that flush started, so it goes out with
// the next flush.
func (m *Metrics) reportFlush(startTime time.Time, numSeries int, err error) {
	if !m.conf.SelfMetrics {
		return
	}
	var status string
	if err != nil {
		status = "failed"
	} else {
		status = "ok"
	}
	m.flushMetric.Add(1, "status", status)
	m.flushSeriesMetric.Add(int64(numSeries), "status", status)
	elapsed := time.Since(startTime)
	elapsedMs := elapsed.Milliseconds()
	m.flushMsMetric.Add(elapsedMs, "status", status)
}

func (m *Metrics) flush(ctx context.Context, timestamp time.Time) error {
	m.metricsLock.Lock()
	metrics := m.metrics
	m.metricsLock.Unlock()
	seriesOfMetrics := make([]map[uint64]*tSeries, len(metrics))
	numSeries := 0
	for i, metric := range metrics {
		series := metric.swapSeries()
		seriesOfMetrics[i] = series
		numSeries += len(series)
	}
	if numSeries == 0 {
		return nil
	}
	defer releaseSeries(seriesOfMetrics)
	if m.conf.Endpoint == "" {
		return nil
	}
	var timestampArray [20]byte
	timestampNanos := timestamp.UnixNano()
	timestampBytes := strconv.AppendInt(timestampArray[:0], timestampNanos, 10)
	startTime := time.Now()
	err := m.send(ctx, metrics, seriesOfMetrics, timestampBytes)
	m.reportFlush(startTime, numSeries, err)
	if err != nil {
		return fmt.Errorf("error while send: %w", err)
	}
	return nil
}

func (m *Metrics) flushWithTimeout(ctx context.Context, timestamp time.Time, isFinal bool) {
	flushCtx, cancel := context.WithTimeout(ctx, m.conf.FlushTimeout)
	defer cancel()
	if err := m.flush(flushCtx, timestamp); err != nil {
		m.conf.Logger.Error(
			"metrics: flush failed",
			"isFinal", isFinal,
			"err", err,
		)
	}
}

// flushContinuously aligns every flush to a wall-clock multiple of Conf.FlushInterval, so all
// processes reporting one measurement land on the same timestamps.
func (m *Metrics) flushContinuously(ctx context.Context) {
	defer close(m.doneCh)
	interval := m.conf.FlushInterval
	for {
		exit := func() bool {
			now := time.Now()
			nextFlush := now.Truncate(interval).Add(interval)
			untilNextFlush := nextFlush.Sub(now)
			timer := time.NewTimer(untilNextFlush)
			defer timer.Stop()
			select {
			case <-ctx.Done():
				return true
			case <-timer.C:
				m.flushWithTimeout(ctx, nextFlush, false)
				return false
			case <-m.closeCh:
				m.flushWithTimeout(ctx, nextFlush, true)
				return true
			}
		}()
		if exit {
			return
		}
	}
}

// Start starts the periodic flush. Call it once, after New and before Close.
func (m *Metrics) Start() {
	ctx := context.Background()
	ctx, cancel := context.WithCancel(ctx)
	m.cancel = cancel
	go m.flushContinuously(ctx)
}

// Close stops the periodic flush and sends what was added since the last one. When ctx ends first,
// it cuts that final flush short and returns the ctx's error. A second call returns an error.
func (m *Metrics) Close(ctx context.Context) error {
	if !m.closed.CompareAndSwap(false, true) {
		return errors.New("metrics: already closed")
	}
	defer m.cancel()
	close(m.closeCh)
	select {
	case <-ctx.Done():
		m.cancel()
		<-m.doneCh
		err := ctx.Err()
		return fmt.Errorf("error while Close: %w", err)
	case <-m.doneCh:
		return nil
	}
}
