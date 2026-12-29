// Copyright 2026 Katakate. Licensed under the Apache License, Version 2.0.

package usage

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/go-logr/logr"
	dto "github.com/prometheus/client_model/go"

	"github.com/Katakate/k7/internal/driver/client"
)

func TestRunningSampleMatchesPrometheus(t *testing.T) {
	var got [][]byte
	sink := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Content-Type") != "application/cloudevents+json" {
			t.Errorf("content type %s", r.Header.Get("Content-Type"))
		}
		body, err := io.ReadAll(r.Body)
		if err != nil {
			t.Error(err)
		}
		got = append(got, body)
		w.WriteHeader(http.StatusNoContent)
	}))
	t.Cleanup(sink.Close)
	drv := &stubUsage{readings: []client.UsageReading{running(5), running(2)}}
	s := newSampler(t, drv, sink.URL)
	box := sized("matched", "uid-a")
	start := time.Date(2026, 11, 28, 18, 0, 0, 0, time.UTC)
	s.now = func() time.Time { return start }
	s.Sample(context.Background(), []Sandbox{box})
	s.now = func() time.Time { return start.Add(2 * time.Second) }
	s.Sample(context.Background(), []Sandbox{box})
	if drv.calls != 2 || len(got) != 2 {
		t.Fatalf("calls %d events posted %d", drv.calls, len(got))
	}
	if ev := decode(t, got[0]); ev.Data["window_start"] != stamp(box.Created) || ev.Data["seconds"] != float64(5) {
		t.Fatalf("first window: %+v", ev.Data)
	}
	var ev struct {
		Type string         `json:"type"`
		Data map[string]any `json:"data"`
	}
	if err := json.Unmarshal(got[1], &ev); err != nil {
		t.Fatal(err)
	}
	if ev.Type != eventType || ev.Data["state"] != "running" || ev.Data["disk"] != "disk_unavailable" || ev.Data["egress"] != "egress_unavailable" {
		t.Fatalf("event: %+v", ev)
	}
	if ev.Data["seconds"] != float64(2) || ev.Data["vcpu_seconds"] != float64(2) || ev.Data["memory_gib_seconds"] != float64(2) {
		t.Fatalf("totals: %+v", ev.Data)
	}
	if got := metricValue(t, s.cfg.Metrics, "k7_usage_sandbox_seconds_total", "matched", "running"); got != 7 {
		t.Fatalf("prometheus sandbox seconds %v", got)
	}
	if got := metricValue(t, s.cfg.Metrics, "k7_usage_vcpu_seconds_total", "matched", "running"); got != 7 {
		t.Fatalf("prometheus vcpu %v", got)
	}
	if series(t, s.cfg.Metrics, "k7_usage_disk_gib_seconds_total") != 0 || series(t, s.cfg.Metrics, "k7_usage_egress_bytes_total") != 0 {
		t.Fatal("unmeasured disk or egress was recorded as a counter")
	}
	if metricValue(t, s.cfg.Metrics, "k7_usage_disk_unavailable_total", "matched", "running") != 2 {
		t.Fatal("disk_unavailable was not recorded")
	}
}

func TestPausedAccruesMemoryNotVCPU(t *testing.T) {
	s := newSampler(t, &stubUsage{readings: []client.UsageReading{paused(4), paused(3)}}, "http://127.0.0.1:9")
	box := sized("matched", "uid-a")
	start := time.Date(2026, 11, 28, 18, 0, 0, 0, time.UTC)
	s.now = func() time.Time { return start }
	s.Sample(context.Background(), []Sandbox{box})
	s.now = func() time.Time { return start.Add(2 * time.Second) }
	s.Sample(context.Background(), []Sandbox{box})
	if metricValue(t, s.cfg.Metrics, "k7_usage_vcpu_seconds_total", "matched", "paused") != 0 {
		t.Fatal("paused sandbox accrued vCPU")
	}
	if metricValue(t, s.cfg.Metrics, "k7_usage_memory_gib_seconds_total", "matched", "paused") != 7 {
		t.Fatal("paused sandbox did not accrue memory")
	}
}

func TestForkIsANewUID(t *testing.T) {
	drv := &stubUsage{readings: []client.UsageReading{running(1), running(1), running(1), running(1)}}
	s := newSampler(t, drv, "http://127.0.0.1:9")
	source := sized("matched", "uid-source")
	child := sized("batch-0", "uid-child")
	start := time.Date(2026, 11, 28, 18, 0, 0, 0, time.UTC)
	s.now = func() time.Time { return start }
	s.Sample(context.Background(), []Sandbox{source, child})
	s.now = func() time.Time { return start.Add(2 * time.Second) }
	s.Sample(context.Background(), []Sandbox{source, child})
	if metricValue(t, s.cfg.Metrics, "k7_usage_sandbox_seconds_total", "matched", "running") != 2 {
		t.Fatal("source total")
	}
	if metricValue(t, s.cfg.Metrics, "k7_usage_sandbox_seconds_total", "batch-0", "running") != 2 {
		t.Fatal("fork total")
	}
	if uid(t, s.cfg.Metrics, "matched") == uid(t, s.cfg.Metrics, "batch-0") || uid(t, s.cfg.Metrics, "batch-0") != "uid-child" {
		t.Fatal("fork reused the source uid")
	}
}

func TestUnsizedSandboxIsNotZero(t *testing.T) {
	s := newSampler(t, &stubUsage{readings: []client.UsageReading{running(1)}}, "http://127.0.0.1:9")
	box := sized("matched", "uid-a")
	box.CPUMilli = 0
	s.Sample(context.Background(), []Sandbox{box})
	if series(t, s.cfg.Metrics, "k7_usage_sandbox_seconds_total") != 0 {
		t.Fatal("unsized sandbox was sampled")
	}
}

func TestMeasuredZeroIsNotUnavailable(t *testing.T) {
	zero := int64(0)
	reading := running(1)
	reading.Disk = &zero
	reading.Egress = &zero
	s := newSampler(t, &stubUsage{readings: []client.UsageReading{reading, reading}}, "http://127.0.0.1:9")
	box := sized("matched", "uid-a")
	start := time.Date(2026, 11, 28, 18, 0, 0, 0, time.UTC)
	s.now = func() time.Time { return start }
	s.Sample(context.Background(), []Sandbox{box})
	s.now = func() time.Time { return start.Add(2 * time.Second) }
	s.Sample(context.Background(), []Sandbox{box})
	if series(t, s.cfg.Metrics, "k7_usage_disk_unavailable_total") != 0 {
		t.Fatal("measured zero was called unavailable")
	}
	if metricValue(t, s.cfg.Metrics, "k7_usage_disk_gib_seconds_total", "matched", "running") != 0 {
		t.Fatal("measured zero disk counter")
	}
}

func TestCursorSurvivesRestart(t *testing.T) {
	dir := t.TempDir()
	start := time.Date(2026, 11, 28, 18, 0, 0, 0, time.UTC)
	first := newSamplerDir(t, &stubUsage{readings: []client.UsageReading{running(5)}}, "http://127.0.0.1:9", dir)
	first.now = func() time.Time { return start }
	box := sized("matched", "uid-a")
	first.Sample(context.Background(), []Sandbox{box})
	second := newSamplerDir(t, &stubUsage{readings: []client.UsageReading{running(2)}}, "http://127.0.0.1:9", dir)
	second.now = func() time.Time { return start.Add(2 * time.Second) }
	second.Sample(context.Background(), []Sandbox{box})
	if metricValue(t, second.cfg.Metrics, "k7_usage_sandbox_seconds_total", "matched", "running") != 2 {
		t.Fatal("restart sampled from creation again")
	}
}

func TestUnmeteredSandboxBillsFromCreation(t *testing.T) {
	s := newSampler(t, &stubUsage{err: client.ErrNotMetered}, "http://127.0.0.1:9")
	box := sized("batch-0", "uid-child")
	start := box.Created.Add(4 * time.Second)
	s.now = func() time.Time { return start }
	s.Sample(context.Background(), []Sandbox{box})
	if metricValue(t, s.cfg.Metrics, "k7_usage_sandbox_seconds_total", "batch-0", "running") != 4 {
		t.Fatal("unmetered sandbox was not billed from creation")
	}
	if metricValue(t, s.cfg.Metrics, "k7_usage_vcpu_seconds_total", "batch-0", "running") != 4 {
		t.Fatal("unmetered sandbox accrued no vCPU")
	}
	if uid(t, s.cfg.Metrics, "batch-0") != "uid-child" {
		t.Fatal("unmetered sandbox lost its uid")
	}
}

func TestSizeKeepsFractionalClasses(t *testing.T) {
	half, err := Size(500, 512<<20)
	if err != nil || half != "0.5c-0.5g" {
		t.Fatalf("half: %s %v", half, err)
	}
	whole, err := Size(2000, 1<<30)
	if err != nil || whole != "2c-1g" {
		t.Fatalf("whole: %s %v", whole, err)
	}
	if _, err := Size(0, 1<<30); err == nil {
		t.Fatal("zero cpu was accepted")
	}
}

type stubUsage struct {
	readings []client.UsageReading
	calls    int
	err      error
}

func (s *stubUsage) Usage(context.Context, string) (client.UsageReading, error) {
	if s.err != nil {
		return client.UsageReading{}, s.err
	}
	if s.calls >= len(s.readings) {
		return client.UsageReading{}, context.Canceled
	}
	reading := s.readings[s.calls]
	s.calls++
	return reading, nil
}

func decode(t *testing.T, raw []byte) struct {
	Type string         `json:"type"`
	Data map[string]any `json:"data"`
} {
	t.Helper()
	var ev struct {
		Type string         `json:"type"`
		Data map[string]any `json:"data"`
	}
	if err := json.Unmarshal(raw, &ev); err != nil {
		t.Fatal(err)
	}
	return ev
}

func running(seconds int64) client.UsageReading {
	return client.UsageReading{SandboxSeconds: seconds, State: "Running"}
}

func paused(seconds int64) client.UsageReading {
	return client.UsageReading{SandboxSeconds: seconds, State: "Paused"}
}

func sized(name, uid string) Sandbox {
	return Sandbox{
		Namespace: "ns", Name: name, UID: uid, RuntimeClass: "k7-fc", PodUID: "pod-" + uid,
		CPUMilli: 1000, MemoryBytes: 1 << 30, Created: time.Date(2026, 11, 28, 17, 0, 0, 0, time.UTC),
	}
}

func newSampler(t *testing.T, drv Reader, sink string) *Sampler {
	t.Helper()
	return newSamplerDir(t, drv, sink, t.TempDir())
}

func newSamplerDir(t *testing.T, drv Reader, sink, dir string) *Sampler {
	t.Helper()
	s, err := New(Config{
		Cluster: "k7", Node: "node-a", SpoolDir: dir, SinkURL: sink,
		Interval: time.Second, SinkTimeout: time.Second, Metrics: NewMetrics(), Log: logr.Discard(), Driver: drv,
	})
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func metricValue(t *testing.T, m *Metrics, name, sandbox, state string) float64 {
	t.Helper()
	for _, family := range families(t, m, name) {
		for _, metric := range family.GetMetric() {
			if label(metric, "sandbox") == sandbox && label(metric, "state") == state {
				return metric.GetCounter().GetValue()
			}
		}
	}
	return 0
}

func series(t *testing.T, m *Metrics, name string) int {
	t.Helper()
	n := 0
	for _, family := range families(t, m, name) {
		n += len(family.GetMetric())
	}
	return n
}

func families(t *testing.T, m *Metrics, name string) []*dto.MetricFamily {
	t.Helper()
	got, err := m.reg.Gather()
	if err != nil {
		t.Fatal(err)
	}
	var out []*dto.MetricFamily
	for _, family := range got {
		if family.GetName() == name {
			out = append(out, family)
		}
	}
	return out
}

func label(metric *dto.Metric, name string) string {
	for _, l := range metric.GetLabel() {
		if l.GetName() == name {
			return l.GetValue()
		}
	}
	return ""
}

func uid(t *testing.T, m *Metrics, sandbox string) string {
	t.Helper()
	for _, family := range families(t, m, "k7_usage_sandbox_seconds_total") {
		for _, metric := range family.GetMetric() {
			if label(metric, "sandbox") == sandbox {
				return label(metric, "sandbox_uid")
			}
		}
	}
	t.Fatalf("no series for %s", sandbox)
	return ""
}
