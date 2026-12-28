package metrics

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"
)

func TestNewPanicsOnUnwritableGlobalTagKey(t *testing.T) {
	tests := []struct {
		name string
		tags []Tag
	}{
		{name: "empty key", tags: []Tag{{Key: "", Value: "v"}}},
		{name: "newline in key", tags: []Tag{{Key: "k\n", Value: "v"}}},
		{name: "leading underscore in key", tags: []Tag{{Key: "_k", Value: "v"}}},
		{name: "repeated key", tags: []Tag{{Key: "k", Value: "v"}, {Key: "k", Value: "w"}}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			conf := Conf{
				Endpoint:   "http://vm.invalid/write",
				GlobalTags: test.tags,
			}
			checkPanics(t, func() {
				New(&conf)
			})
		})
	}
}

func TestFlushWritesEveryAggregate(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var transport tFakeTransport
		m := startMetrics(&transport, Conf{})
		rtt := m.Metric("rtt_ms", Count|Sum|Avg|Min|Max|Last, "region")
		for _, value := range []int64{10, 30, 20, -5, 1} {
			rtt.Add(value, "region", "eu-1")
		}
		negative := m.Metric("delta", Avg, "region")
		negative.Add(-3, "region", "eu-1")
		negative.Add(-4, "region", "eu-1")
		time.Sleep(time.Minute)
		synctest.Wait()
		transport.checkBodies(t, []string{
			"delta,region=eu-1 avg=-3.5 " + firstFlush,
			"rtt_ms,region=eu-1 count=5i,sum=56i,avg=11.2,min=-5i,max=30i,last=1i " + firstFlush,
		})
		closeMetrics(t, m)
	})
}

func TestFlushWritesOnlyChosenAggregates(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var transport tFakeTransport
		m := startMetrics(&transport, Conf{})
		shares := m.Metric("shares", Count)
		latency := m.Metric("latency", Min|Last)
		depth := m.Metric("depth", Sum|Max)
		for _, value := range []int64{7, 3, 5} {
			shares.Add(value)
			latency.Add(value)
			depth.Add(value)
		}
		time.Sleep(time.Minute)
		synctest.Wait()
		transport.checkBodies(t, []string{
			"depth sum=15i,max=7i " + firstFlush,
			"latency min=3i,last=5i " + firstFlush,
			"shares count=3i " + firstFlush,
		})
		closeMetrics(t, m)
	})
}

func TestFlushWritesLineProtocolRules(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var transport tFakeTransport
		conf := Conf{
			GlobalTags: []Tag{
				{Key: "env", Value: "prod"},
				{Key: "zone", Value: ""},
				{Key: "dc name", Value: "a,b\nc"},
			},
		}
		m := startMetrics(&transport, conf)
		shares := m.Metric(`proxy shares,x\y=z`, Count, "re gion", "pool")
		shares.Add(1, "re gion", "eu,1 a=b\\c\nd", "pool", "")
		split := m.Metric("split", Count, "a", "b")
		split.Add(1, "a", "x", "b", "")
		split.Add(1, "a", "", "b", "x")
		time.Sleep(time.Minute)
		synctest.Wait()
		transport.checkBodies(t, []string{
			`proxy\ shares\,x\\y=z,env=prod,dc\ name=a\,b_c,re\ gion=eu\,1\ a\=b\\c_d count=1i ` + firstFlush,
			`split,env=prod,dc\ name=a\,b_c,a=x count=1i ` + firstFlush,
			`split,env=prod,dc\ name=a\,b_c,b=x count=1i ` + firstFlush,
		})
		closeMetrics(t, m)
	})
}

func TestFlushIsAlignedToTheMinuteAndSkipsEmptyIntervals(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var transport tFakeTransport
		m := startMetrics(&transport, Conf{})
		shares := m.Metric("shares", Count)
		time.Sleep(30 * time.Second)
		shares.Add(1)
		time.Sleep(2 * time.Minute)
		shares.Add(1)
		time.Sleep(time.Minute)
		synctest.Wait()
		transport.checkTimes(t, time.Minute, 3*time.Minute)
		closeMetrics(t, m)
	})
}

func TestFlushRetriesTransientFailuresWithBackoff(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		statuses := []int{
			statusTransportError,
			http.StatusInternalServerError,
			http.StatusTooManyRequests,
			http.StatusNoContent,
		}
		transport := tFakeTransport{
			statusFn: func(n int) int {
				return statuses[n-1]
			},
		}
		conf := Conf{
			MaxRetries:             3,
			RetryBackoff:           time.Second,
			RetryBackoffMultiplier: 2,
		}
		m := startMetrics(&transport, conf)
		shares := m.Metric("shares", Count)
		shares.Add(1)
		time.Sleep(2 * time.Minute)
		synctest.Wait()
		line := []string{
			"shares count=1i " + firstFlush,
		}
		transport.checkBodies(t, line, line, line, line)
		transport.checkTimes(t, time.Minute, time.Minute+time.Second, time.Minute+3*time.Second, time.Minute+7*time.Second)
		closeMetrics(t, m)
	})
}

func TestFlushRetriesWithoutBackoff(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		transport := tFakeTransport{
			statusFn: func(n int) int {
				if n == 1 {
					return http.StatusServiceUnavailable
				}
				return http.StatusNoContent
			},
		}
		m := startMetrics(&transport, Conf{MaxRetries: 1})
		shares := m.Metric("shares", Count)
		shares.Add(1)
		closeMetrics(t, m)
		line := []string{"shares count=1i " + firstFlush}
		transport.checkBodies(t, line, line)
		transport.checkTimes(t, 0, 0)
	})
}

func TestFlushGivesUpAfterMaxRetries(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		transport := tFakeTransport{
			statusFn: func(int) int {
				return http.StatusServiceUnavailable
			},
		}
		conf := Conf{
			MaxRetries:   2,
			RetryBackoff: time.Second,
		}
		m := startMetrics(&transport, conf)
		shares := m.Metric("shares", Count)
		shares.Add(1)
		time.Sleep(2 * time.Minute)
		synctest.Wait()
		transport.checkTimes(t, time.Minute, time.Minute+time.Second, time.Minute+2*time.Second)
		closeMetrics(t, m)
	})
}

func TestFlushDoesNotRetry4xx(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		transport := tFakeTransport{
			statusFn: func(int) int {
				return http.StatusBadRequest
			},
		}
		conf := Conf{
			MaxRetries:   3,
			RetryBackoff: time.Second,
		}
		m := startMetrics(&transport, conf)
		shares := m.Metric("shares", Count)
		shares.Add(1)
		time.Sleep(2 * time.Minute)
		synctest.Wait()
		transport.checkTimes(t, time.Minute)
		closeMetrics(t, m)
	})
}

func TestSelfMetricsDescribeThePreviousFlush(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		statuses := []int{
			http.StatusServiceUnavailable,
			http.StatusNoContent,
			http.StatusNoContent,
			http.StatusNoContent,
		}
		transport := tFakeTransport{
			statusFn: func(n int) int {
				return statuses[n-1]
			},
		}
		conf := Conf{
			MaxRetries:   1,
			RetryBackoff: time.Second,
			SelfMetrics:  true,
		}
		m := startMetrics(&transport, conf)
		shares := m.Metric("shares", Count)
		shares.Add(1)
		time.Sleep(2 * time.Minute)
		synctest.Wait()
		line := []string{
			"shares count=1i " + firstFlush,
		}
		secondFlush := strconv.FormatInt(946684920000000000, 10)
		transport.checkBodies(t, line, line, []string{
			"metrics_flush,status=ok count=1i " + secondFlush,
			"metrics_flush_attempt,result=ok,statusCode=204 count=1i " + secondFlush,
			"metrics_flush_attempt,result=transient,statusCode=503 count=1i " + secondFlush,
			"metrics_flush_ms,status=ok count=1i,sum=1000i,avg=1000,min=1000i,max=1000i " + secondFlush,
			"metrics_flush_series,status=ok sum=1i " + secondFlush,
		})
		closeMetrics(t, m)
	})
}

func TestEmptyEndpointSendsNothing(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var transport tFakeTransport
		conf := Conf{
			HttpClient: &http.Client{
				Transport: &transport,
			},
			SelfMetrics: true,
		}
		m := New(&conf)
		m.Start()
		shares := m.Metric("shares", Count)
		shares.Add(1)
		time.Sleep(2 * time.Minute)
		shares.Add(1)
		closeMetrics(t, m)
		transport.checkTimes(t)
	})
}

func TestCloseSendsFinalBatch(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var transport tFakeTransport
		m := startMetrics(&transport, Conf{})
		shares := m.Metric("shares", Count)
		shares.Add(1)
		time.Sleep(10 * time.Second)
		start := time.Now()
		closeMetrics(t, m)
		if elapsed := time.Since(start); elapsed != 0 {
			t.Errorf("Close took %v, want 0", elapsed)
		}
		transport.checkBodies(t, []string{
			"shares count=1i " + firstFlush,
		})
		transport.checkTimes(t, 10*time.Second)
	})
}

func TestCloseReturnsCtxErrorWhenCutShort(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		transport := tFakeTransport{
			statusFn: func(int) int {
				return statusHang
			},
		}
		m := startMetrics(&transport, Conf{})
		shares := m.Metric("shares", Count)
		shares.Add(1)
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		start := time.Now()
		err := m.Close(ctx)
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("Close returned %v, want context.DeadlineExceeded", err)
		}
		if elapsed := time.Since(start); elapsed != 5*time.Second {
			t.Errorf("Close took %v, want 5s", elapsed)
		}
	})
}

func TestCloseCancelsRetryBackoff(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		transport := tFakeTransport{
			statusFn: func(int) int {
				return http.StatusServiceUnavailable
			},
		}
		conf := Conf{
			MaxRetries:   1,
			RetryBackoff: 10 * time.Second,
		}
		m := startMetrics(&transport, conf)
		shares := m.Metric("shares", Count)
		shares.Add(1)
		parent := t.Context()
		ctx, cancel := context.WithTimeout(parent, 5*time.Second)
		defer cancel()
		start := time.Now()
		err := m.Close(ctx)
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("Close returned %v, want context.DeadlineExceeded", err)
		}
		if elapsed := time.Since(start); elapsed != 5*time.Second {
			t.Errorf("Close took %v, want 5s", elapsed)
		}
		transport.checkTimes(t, 0)
	})
}

type tFailingCloseBody struct{}

func (*tFailingCloseBody) Read([]byte) (int, error) {
	return 0, io.EOF
}

func (*tFailingCloseBody) Close() error {
	return errors.New("simulated response close failure")
}

func TestFlushLogsResponseCloseFailure(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var logs bytes.Buffer
		handler := slog.NewTextHandler(&logs, nil)
		logger := slog.New(handler)
		transport := tFakeTransport{responseBody: &tFailingCloseBody{}}
		m := startMetrics(&transport, Conf{Logger: logger})
		shares := m.Metric("shares", Count)
		shares.Add(1)
		closeMetrics(t, m)
		logged := logs.String()
		_, warning, _ := strings.Cut(logged, " ")
		want := "level=WARN msg=\"metrics: close failed\" err=\"simulated response close failure\"\n"
		if warning != want {
			t.Errorf("logged %q, want %q after the timestamp", logged, want)
		}
	})
}

func TestCloseReturnsErrorOnSecondCall(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var transport tFakeTransport
		m := startMetrics(&transport, Conf{})
		closeMetrics(t, m)
		if err := m.Close(t.Context()); err == nil {
			t.Error("second Close returned nil")
		}
	})
}

func TestAddFromManyGoroutines(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const (
			numGoroutines = 64
			numAdds       = 1000
		)
		var transport tFakeTransport
		m := startMetrics(&transport, Conf{})
		shares := m.Metric("shares", Count|Sum|Min|Max, "region")
		var group sync.WaitGroup
		for g := range numGoroutines {
			region := "eu-" + strconv.Itoa(g%2)
			group.Go(func() {
				for i := range numAdds {
					shares.Add(int64(i), "region", region)
				}
			})
		}
		group.Wait()
		closeMetrics(t, m)
		transport.checkBodies(t, []string{
			"shares,region=eu-0 count=32000i,sum=15984000i,min=0i,max=999i " + firstFlush,
			"shares,region=eu-1 count=32000i,sum=15984000i,min=0i,max=999i " + firstFlush,
		})
	})
}
