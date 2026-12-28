package metrics

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math/rand/v2"
	"net/http"
	"net/url"
	"strings"
	"testing"
	"testing/iotest"
	"testing/synctest"
	"time"
)

func TestNewRejectsFlushTimeoutEqualToInterval(t *testing.T) {
	conf := Conf{
		FlushInterval: time.Minute,
		FlushTimeout:  time.Minute,
	}
	checkPanics(t, func() {
		New(&conf)
	})
}

func TestNewClampsNegativeMaxRetries(t *testing.T) {
	m := New(&Conf{
		MaxRetries: -1,
	})
	if retries := m.conf.MaxRetries; retries != 0 {
		t.Errorf("MaxRetries = %d, want 0", retries)
	}
}

func TestPostRejectsInvalidEndpoint(t *testing.T) {
	const endpoint = ":invalid"
	m := New(&Conf{
		Endpoint: endpoint,
	})
	ctx := t.Context()
	status, err := m.post(ctx, http.NoBody)
	if status != 0 {
		t.Errorf("post status = %d, want 0", status)
	}
	urlErr, ok := errors.AsType[*url.Error](err)
	if !ok {
		t.Fatalf("post error = %v, want *url.Error", err)
	}
	if urlErr.URL != endpoint {
		t.Errorf("URL in post error = %q, want %q", urlErr.URL, endpoint)
	}
}

func TestPostLogsResponseDrainFailure(t *testing.T) {
	var logs bytes.Buffer
	handler := slog.NewTextHandler(&logs, nil)
	logger := slog.New(handler)
	reader := iotest.ErrReader(io.ErrUnexpectedEOF)
	transport := tFakeTransport{
		statusFn: func(int) int {
			return http.StatusServiceUnavailable
		},
		responseBody: io.NopCloser(reader),
	}
	m := New(&Conf{
		Endpoint:        "http://vm.invalid/write",
		DisableGzipBody: true,
		HttpClient: &http.Client{
			Transport: &transport,
		},
		Logger: logger,
	})
	ctx := t.Context()
	status, err := m.post(ctx, http.NoBody)
	if status != http.StatusServiceUnavailable {
		t.Errorf("post status = %d, want 503", status)
	}
	if err == nil {
		t.Fatal("post returned no error, want unexpected status code 503")
	}
	if got := err.Error(); got != "unexpected status code 503" {
		t.Errorf("post error = %q, want unexpected status code 503", got)
	}
	logged := logs.String()
	_, warning, _ := strings.Cut(logged, " ")
	want := "level=WARN msg=\"metrics: drain response body failed\" err=\"unexpected EOF\"\n"
	if warning != want {
		t.Errorf("logged %q, want %q after the timestamp", logged, want)
	}
}

type tEarlyResponseTransport struct{}

func (*tEarlyResponseTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	if err := req.Body.Close(); err != nil {
		return nil, fmt.Errorf("close unread request body: %w", err)
	}
	return &http.Response{
		StatusCode: http.StatusNoContent,
		Body:       http.NoBody,
	}, nil
}

func TestFlushPropagatesBodyWriteFailureAfterEarlyResponse(t *testing.T) {
	const (
		alphabet     = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789-_"
		largeTagSize = 12 * 1024
	)
	source := rand.NewPCG(1, 2)
	random := rand.New(source)
	valueBytes := make([]byte, largeTagSize)
	for i := range valueBytes {
		index := random.N(len(alphabet))
		valueBytes[i] = alphabet[index]
	}
	value := string(valueBytes)
	tests := []struct {
		name            string
		disableGzipBody bool
		operation       string
	}{
		{name: "plain text", disableGzipBody: true, operation: "Write"},
		{name: "gzip", operation: "Close"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				m := New(&Conf{
					Endpoint:        "http://vm.invalid/write",
					DisableGzipBody: test.disableGzipBody,
					HttpClient: &http.Client{
						Transport: &tEarlyResponseTransport{},
					},
				})
				shares := m.Metric("shares", Count, "value")
				shares.Add(1, "value", value)
				parent := t.Context()
				ctx, cancel := context.WithTimeout(parent, time.Second)
				defer cancel()
				timestamp := time.Now()
				err := m.flush(ctx, timestamp)
				if !errors.Is(err, io.ErrClosedPipe) {
					t.Fatalf("flush error = %v, want io.ErrClosedPipe", err)
				}
				want := "error while " + test.operation + ": "
				got := err.Error()
				if !strings.Contains(got, want) {
					t.Errorf("flush error = %q, want the failed operation %q", got, test.operation)
				}
			})
		})
	}
}

func TestWaitWithoutBackoffHonorsCanceledContext(t *testing.T) {
	parent := t.Context()
	ctx, cancel := context.WithCancel(parent)
	cancel()
	err := wait(ctx, 0)
	if !errors.Is(err, context.Canceled) {
		t.Errorf("wait returned %v, want context.Canceled", err)
	}
}

func TestSelfMetricsRecordFailedFlush(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		transport := tFakeTransport{
			statusFn: func(n int) int {
				if n == 1 {
					return http.StatusServiceUnavailable
				}
				return http.StatusNoContent
			},
		}
		conf := Conf{
			SelfMetrics: true,
		}
		m := startMetrics(&transport, conf)
		shares := m.Metric("shares", Count)
		shares.Add(1)
		time.Sleep(2 * time.Minute)
		synctest.Wait()
		const secondFlush = "946684920000000000"
		transport.checkBodies(t, []string{"shares count=1i " + firstFlush}, []string{
			"metrics_flush,status=failed count=1i " + secondFlush,
			"metrics_flush_attempt,result=transient,statusCode=503 count=1i " + secondFlush,
			"metrics_flush_ms,status=failed count=1i,sum=0i,avg=0,min=0i,max=0i " + secondFlush,
			"metrics_flush_series,status=failed sum=1i " + secondFlush,
		})
		closeMetrics(t, m)
	})
}

func TestFlushLoopStopsOnCancellation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := New(&Conf{})
		defer close(m.closeCh)
		m.Start()
		synctest.Wait()
		m.cancel()
		synctest.Wait()
		select {
		case <-m.doneCh:
		default:
			t.Fatal("flush loop still running after cancellation")
		}
	})
}
