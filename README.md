# metrik

A small, self-contained Prometheus-style metrics registry for Go, and the
two ways out of it:

- `metrik`: `Set`, `Counter`, `FloatCounter`, `Gauge` and `Histogram`, plus
  `GoMetrics` (the Go runtime) and `ProcessMetrics` (this OS process, Linux
  only). Names and labels are separate arguments, slog-style, so a label
  value never needs escaping.
- `metrik/remotewrite`: `Pusher`, a Prometheus remote-write 1.0 sender
  (protobuf and snappy, queue, batching, backoff, retry) that pushes a `Set`
  whenever the caller says, each sample with the caller's own timestamp; and
  `WritePrometheus`, the same snapshot as Prometheus text for a `/metrics`
  handler.

No dependency on `client_golang`: only `github.com/golang/snappy` and
`golang.org/x/sys`.

```go
set := metrik.NewSet()
cycles := set.NewCounter("app_cycles_total")

p, err := remotewrite.NewPusher(set, "http://victoria:8428/api/v1/write",
	remotewrite.Options{UserAgent: "app", Prefix: "app_"})
if err != nil {
	return err
}
defer p.Close()

for range ticker.C {
	cycles.Inc()
	p.Push(ctx, time.Now())
}
```

`Counter`, `FloatCounter` and `Gauge`, `GoMetrics` and `ProcessMetrics` are
ported from [VictoriaMetrics/metrics](https://github.com/VictoriaMetrics/metrics)
(Copyright (c) 2019 VictoriaMetrics, MIT licensed); `NOTICE` holds its
license and names the files.
