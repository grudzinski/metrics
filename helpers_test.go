package metrics

import (
	"cmp"
	"compress/gzip"
	"errors"
	"io"
	"net/http"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
)

// firstFlush is the timestamp of the first flush in a synctest bubble, which starts at
// 2000-01-01T00:00:00Z: one minute later, in nanoseconds.
const firstFlush = "946684860000000000"

func checkPanics(t *testing.T, fn func()) {
	t.Helper()
	defer func() {
		if recover() == nil {
			t.Error("did not panic")
		}
	}()
	fn()
}

// Status codes of tFakeTransport besides HTTP ones.
const (
	statusTransportError = 0
	statusHang           = -1
)

type tRequest struct {
	time  time.Time
	lines []string
}

// tFakeTransport answers the n-th request (from 1) with statusFn(n), or 204 when statusFn is nil,
// and records every request's time and sorted body lines.
type tFakeTransport struct {
	statusFn     func(n int) int
	responseBody io.ReadCloser
	lock         sync.Mutex
	requests     []tRequest
}

func readLines(req *http.Request) ([]string, error) {
	body := req.Body
	defer body.Close()
	var reader io.Reader
	if req.Header.Get("Content-Encoding") == "gzip" {
		gzipReader, err := gzip.NewReader(body)
		if err != nil {
			return nil, err
		}
		reader = gzipReader
	} else {
		reader = body
	}
	data, err := io.ReadAll(reader)
	if err != nil {
		return nil, err
	}
	text := strings.TrimSuffix(string(data), "\n")
	lines := strings.Split(text, "\n")
	slices.Sort(lines)
	return lines, nil
}

func (f *tFakeTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	f.lock.Lock()
	n := len(f.requests) + 1
	f.lock.Unlock()
	status := http.StatusNoContent
	if f.statusFn != nil {
		status = f.statusFn(n)
	}
	if status == statusHang {
		ctx := req.Context()
		<-ctx.Done()
		return nil, ctx.Err()
	}
	lines, err := readLines(req)
	if err != nil {
		return nil, err
	}
	f.lock.Lock()
	f.requests = append(f.requests, tRequest{
		time:  time.Now(),
		lines: lines,
	})
	f.lock.Unlock()
	if status == statusTransportError {
		return nil, errors.New("simulated transport error")
	}
	responseBody := cmp.Or[io.ReadCloser](f.responseBody, http.NoBody)
	res := &http.Response{
		StatusCode: status,
		Body:       responseBody,
		Request:    req,
	}
	return res, nil
}

func (f *tFakeTransport) checkBodies(t *testing.T, want ...[]string) {
	t.Helper()
	f.lock.Lock()
	defer f.lock.Unlock()
	if len(f.requests) != len(want) {
		t.Fatalf("got %d requests %v, want %d", len(f.requests), f.requests, len(want))
	}
	for i, request := range f.requests {
		if !slices.Equal(request.lines, want[i]) {
			t.Errorf("request %d:\ngot  %q\nwant %q", i+1, request.lines, want[i])
		}
	}
}

func (f *tFakeTransport) checkTimes(t *testing.T, want ...time.Duration) {
	t.Helper()
	f.lock.Lock()
	defer f.lock.Unlock()
	if len(f.requests) != len(want) {
		t.Fatalf("got %d requests, want %d", len(f.requests), len(want))
	}
	start := time.Date(2000, 1, 1, 0, 0, 0, 0, time.UTC)
	for i, request := range f.requests {
		elapsed := request.time.Sub(start)
		if elapsed != want[i] {
			t.Errorf("request %d at %v, want %v", i+1, elapsed, want[i])
		}
	}
}

func startMetrics(transport *tFakeTransport, conf Conf) *Metrics {
	conf.Endpoint = "http://vm.invalid/write"
	conf.HttpClient = &http.Client{
		Transport: transport,
	}
	m := New(&conf)
	m.Start()
	return m
}

func closeMetrics(t *testing.T, m *Metrics) {
	t.Helper()
	if err := m.Close(t.Context()); err != nil {
		t.Fatalf("Close: %v", err)
	}
}
