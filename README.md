# metrics

This Go library was built primarily to report metrics directly to VictoriaMetrics, replacing a
StatsD and Telegraf pipeline. It aggregates integer samples by tag in the application and sends
them over HTTP using InfluxDB line protocol. It flushes once a minute by default.

```sh
go get github.com/grudzinski/metrics
```

Set `endpoint` to your write URL. Call `Close` once at shutdown with a deadline on `ctx`.

```go
client := metrics.New(&metrics.Conf{Endpoint: endpoint})
client.Start()
latency := client.Metric("request_ms", metrics.Count|metrics.Avg, "route")
latency.Add(41, "route", "/health")
latency.Add(43, "route", "/health")
if err := client.Close(ctx); err != nil {
	return err
}
```

`Add` takes tag keys and values in declaration order. It allocates nothing for an existing series
in the current flush interval.

[API reference](https://pkg.go.dev/github.com/grudzinski/metrics) · [MIT License](LICENSE)
