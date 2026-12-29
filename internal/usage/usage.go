// Copyright 2026 Katakate. Licensed under the Apache License, Version 2.0.
package usage

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	driverclient "github.com/Katakate/k7/internal/driver/client"
	"github.com/go-logr/logr"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"io"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	sandboxv1 "sigs.k8s.io/agent-sandbox/api/v1beta1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"strconv"
	"strings"
	"time"
)

const (
	eventType  = "io.katakate.k7.sandbox.usage.v1"
	timeLayout = "2006-01-02T15:04:05.000Z07:00"
)

var metricLabels = []string{"namespace", "sandbox", "sandbox_uid", "runtime_class", "state", "size_class"}

type Sandbox struct {
	Namespace, Name, UID, RuntimeClass, PodUID string
	CPUMilli, MemoryBytes                      int64
	Created                                    time.Time
}
type Reader interface {
	Usage(context.Context, string) (driverclient.UsageReading, error)
}
type Config struct {
	Cluster, Node, SpoolDir, SinkURL string
	Batch                            bool
	HeadersFile, HeadersKey          string
	Interval, SinkTimeout            time.Duration
	Metrics                          *Metrics
	Log                              logr.Logger
	Driver                           Reader
}
type Metrics struct {
	reg      *prometheus.Registry
	vec      map[string]*prometheus.CounterVec
	failures prometheus.Counter
}

func NewMetrics() *Metrics {
	m := &Metrics{reg: prometheus.NewRegistry(), vec: map[string]*prometheus.CounterVec{}}
	for name, help := range map[string]string{
		"k7_usage_sandbox_seconds_total":      "Sandbox seconds closed by the sampler.",
		"k7_usage_vcpu_seconds_total":         "Reserved vCPU-seconds. Paused samples add zero.",
		"k7_usage_memory_gib_seconds_total":   "Reserved memory GiB-seconds, including paused samples.",
		"k7_usage_snapshot_gib_seconds_total": "Snapshot GiB-seconds reported by the driver.",
		"k7_usage_replica_gib_seconds_total":  "Replica GiB-seconds reported by the driver.",
		"k7_usage_disk_gib_seconds_total":     "Disk GiB-seconds the driver measured.",
		"k7_usage_egress_bytes_total":         "Egress bytes the driver measured.",
		"k7_usage_disk_unavailable_total":     "Samples whose disk the driver could not measure.",
		"k7_usage_egress_unavailable_total":   "Samples whose egress the driver could not measure.",
	} {
		c := prometheus.NewCounterVec(prometheus.CounterOpts{Name: name, Help: help}, metricLabels)
		m.reg.MustRegister(c)
		m.vec[name] = c
	}
	m.failures = prometheus.NewCounter(prometheus.CounterOpts{Name: "k7_usage_sample_failures_total", Help: "Samples that recorded no usage event."})
	m.reg.MustRegister(m.failures)
	return m
}
func (m *Metrics) Handler() http.Handler {
	return promhttp.HandlerFor(m.reg, promhttp.HandlerOpts{ErrorHandling: promhttp.HTTPErrorOnError})
}
func (m *Metrics) Fail() { m.failures.Inc() }

type Sampler struct {
	cfg     Config
	disk    *spool
	seen    map[string]time.Time
	pending [][]byte
	http    *http.Client
	now     func() time.Time
}

func New(cfg Config) (*Sampler, error) {
	if cfg.Cluster == "" || cfg.Node == "" || cfg.Driver == nil || cfg.Metrics == nil {
		return nil, fmt.Errorf("usage sampler requires cluster, node, driver, and metrics")
	}
	if cfg.Interval <= 0 || cfg.SinkTimeout <= 0 {
		return nil, fmt.Errorf("usage sample interval and sink timeout must be positive")
	}
	u, err := url.Parse(cfg.SinkURL)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return nil, fmt.Errorf("usage sink url must be an absolute http or https url, got %q", cfg.SinkURL)
	}
	if cfg.Batch {
		if !strings.HasSuffix(strings.TrimRight(u.Path, "/"), usageEventsPath) {
			return nil, fmt.Errorf("usage batch sink url must end with %s, got %q", usageEventsPath, cfg.SinkURL)
		}
		if cfg.HeadersFile == "" || cfg.HeadersKey == "" {
			return nil, fmt.Errorf("usage batch sink requires a headers file and key")
		}
		if _, err := loadHeaders(cfg.HeadersFile, cfg.HeadersKey); err != nil {
			return nil, err
		}
	} else if cfg.HeadersFile != "" || cfg.HeadersKey != "" {
		return nil, fmt.Errorf("usage headers file and key require batch mode")
	}
	store, err := openSpool(cfg.SpoolDir)
	if err != nil {
		return nil, err
	}
	seen, err := store.loadCursors()
	if err != nil {
		return nil, err
	}
	pending, err := store.pending()
	if err != nil {
		return nil, err
	}
	return &Sampler{cfg: cfg, disk: store, seen: seen, pending: pending, http: &http.Client{Timeout: cfg.SinkTimeout}, now: time.Now}, nil
}
func (s *Sampler) Sample(ctx context.Context, boxes []Sandbox) {
	for i := range boxes {
		if err := s.one(ctx, boxes[i]); err != nil {
			s.cfg.Metrics.Fail()
			s.cfg.Log.Error(err, "usage sample failed", "sandbox", boxes[i].Name, "namespace", boxes[i].Namespace)
		}
	}
	if err := s.flush(ctx); err != nil {
		s.cfg.Log.Error(err, "Usage sink failed")
	}
}
func (s *Sampler) flush(ctx context.Context) error {
	if s.cfg.Batch {
		return s.flushBatch(ctx)
	}
	for len(s.pending) > 0 {
		if err := s.post(ctx, s.pending[0], "application/cloudevents+json", nil); err != nil {
			return err
		}
		if err := s.disk.drop(s.pending[0]); err != nil {
			return err
		}
		s.pending = s.pending[1:]
	}
	return nil
}
func (s *Sampler) one(ctx context.Context, box Sandbox) error {
	if box.Namespace == "" || box.Name == "" || box.UID == "" || box.PodUID == "" || box.RuntimeClass == "" || box.Created.IsZero() {
		return fmt.Errorf("usage sandbox %s/%s is incomplete", box.Namespace, box.Name)
	}
	class, err := Size(box.CPUMilli, box.MemoryBytes)
	if err != nil {
		return fmt.Errorf("sandbox %s/%s: %w", box.Namespace, box.Name, err)
	}
	reading, err := s.cfg.Driver.Usage(ctx, box.PodUID)
	notMetered := errors.Is(err, driverclient.ErrNotMetered)
	if err != nil && !notMetered {
		return err
	}
	now := s.now().UTC()
	prev, seen := s.seen[box.UID]
	if !seen {
		prev = box.Created.UTC()
	}
	if !now.After(prev) {
		return fmt.Errorf("usage clock did not advance for %s/%s", box.Namespace, box.Name)
	}
	if notMetered {
		reading = driverclient.UsageReading{SandboxSeconds: int64(now.Sub(prev).Seconds()), State: "Running"}
	}
	state, err := driverState(reading.State)
	if err != nil {
		return err
	}
	seconds := reading.SandboxSeconds
	vcpu := float64(seconds) * float64(box.CPUMilli) / 1000
	if state == "paused" {
		vcpu = 0
	}
	memory := float64(seconds) * float64(box.MemoryBytes) / float64(int64(1)<<30)
	if err := s.record(eventType, box, "sandbox", now, map[string]any{
		"namespace": box.Namespace, "sandbox": box.Name, "sandbox_uid": box.UID, "runtime_class": box.RuntimeClass,
		"state": state, "size_class": class, "window_start": stamp(prev), "window_end": stamp(now),
		"seconds": seconds, "vcpu_seconds": vcpu, "memory_gib_seconds": memory,
		"snapshot_gib_seconds": reading.SnapshotGibSeconds, "replica_gib_seconds": reading.ReplicaGibSeconds,
		"disk": measurement("disk_unavailable", reading.Disk), "egress": measurement("egress_unavailable", reading.Egress),
	}); err != nil {
		return err
	}
	s.observe(box, class, state, seconds, vcpu, memory, reading)
	s.seen[box.UID] = now
	if err := s.disk.storeCursors(s.seen); err != nil {
		return err
	}
	s.cfg.Log.Info("Usage event", "sandbox", box.Name, "namespace", box.Namespace, "sandboxUID", box.UID, "state", state,
		"seconds", seconds, "vcpuSeconds", vcpu, "memoryGibSeconds", memory,
		"disk", shown("disk_unavailable", reading.Disk), "egress", shown("egress_unavailable", reading.Egress))
	return nil
}
func (s *Sampler) observe(box Sandbox, class, state string, seconds int64, vcpu, memory float64, reading driverclient.UsageReading) {
	l := prometheus.Labels{"namespace": box.Namespace, "sandbox": box.Name, "sandbox_uid": box.UID, "runtime_class": box.RuntimeClass, "state": state, "size_class": class}
	add := func(name string, v float64) { s.cfg.Metrics.vec[name].With(l).Add(v) }
	add("k7_usage_sandbox_seconds_total", float64(seconds))
	add("k7_usage_vcpu_seconds_total", float64(vcpu))
	add("k7_usage_memory_gib_seconds_total", float64(memory))
	add("k7_usage_snapshot_gib_seconds_total", float64(reading.SnapshotGibSeconds))
	add("k7_usage_replica_gib_seconds_total", float64(reading.ReplicaGibSeconds))
	if reading.Disk == nil {
		add("k7_usage_disk_unavailable_total", 1)
	} else {
		add("k7_usage_disk_gib_seconds_total", float64(*reading.Disk))
	}
	if reading.Egress == nil {
		add("k7_usage_egress_unavailable_total", 1)
	} else {
		add("k7_usage_egress_bytes_total", float64(*reading.Egress))
	}
}
func Size(cpuMilli, memoryBytes int64) (string, error) {
	const mib = int64(1 << 20)
	if cpuMilli <= 0 {
		return "", fmt.Errorf("cpu limit must be positive, got %dm", cpuMilli)
	}
	if memoryBytes <= 0 || memoryBytes%mib != 0 {
		return "", fmt.Errorf("memory limit must be a positive whole number of MiB, got %d bytes", memoryBytes)
	}
	return fmt.Sprintf("%sc-%sg", formatUnit(cpuMilli, 1000), formatUnit(memoryBytes, 1<<30)), nil
}
func formatUnit(numer, denom int64) string {
	return strconv.FormatFloat(float64(numer)/float64(denom), 'f', -1, 64)
}
func driverState(state string) (string, error) {
	switch state {
	case "Running":
		return "running", nil
	case "Paused":
		return "paused", nil
	default:
		return "", fmt.Errorf("usage state %q is not Running or Paused", state)
	}
}
func measurement(unavailable string, value *int64) any {
	if value == nil {
		return unavailable
	}
	return *value
}
func shown(unavailable string, value *int64) string {
	if value == nil {
		return unavailable
	}
	return strconv.FormatInt(*value, 10)
}
func (s *Sampler) record(kind string, box Sandbox, meter string, end time.Time, data map[string]any) error {
	start, _ := data["window_start"].(string)
	if start == "" {
		start, _ = data["gap_start"].(string)
	}
	sum := sha256.Sum256([]byte(s.cfg.Cluster + "\n" + box.UID + "\n" + meter + "\n" + start))
	raw, err := json.Marshal(map[string]any{
		"specversion": "1.0", "type": kind, "source": "k7://" + s.cfg.Cluster + "/node/" + s.cfg.Node,
		"subject": "-/" + box.Namespace + "/" + box.Name, "id": hex.EncodeToString(sum[:]), "time": stamp(end),
		"datacontenttype": "application/json", "data": data,
	})
	if err != nil {
		return err
	}
	if err := s.disk.append(raw); err != nil {
		return err
	}
	s.pending = append(s.pending, raw)
	return nil
}
func stamp(t time.Time) string { return t.UTC().Format(timeLayout) }
func (s *Sampler) post(ctx context.Context, body []byte, contentType string, headers map[string]string) error {
	call, cancel := context.WithTimeout(ctx, s.cfg.SinkTimeout)
	defer cancel()
	req, err := http.NewRequestWithContext(call, http.MethodPost, s.cfg.SinkURL, bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", contentType)
	for name, value := range headers {
		req.Header.Set(name, value)
	}
	resp, err := s.http.Do(req)
	if err != nil {
		return err
	}
	text, readErr := io.ReadAll(io.LimitReader(resp.Body, 512))
	closeErr := resp.Body.Close()
	if resp.StatusCode/100 != 2 {
		return fmt.Errorf("usage sink status %d: %s", resp.StatusCode, text)
	}
	return errors.Join(readErr, closeErr)
}
func List(ctx context.Context, c client.Reader, node string) ([]Sandbox, error) {
	if node == "" || c == nil {
		return nil, fmt.Errorf("usage list requires a node name and a reader")
	}
	var listed corev1.PodList
	if err := c.List(ctx, &listed, client.MatchingFields{"spec.nodeName": node}); err != nil {
		return nil, err
	}
	out := make([]Sandbox, 0, len(listed.Items))
	for i := range listed.Items {
		pod := &listed.Items[i]
		deleting := pod.DeletionTimestamp != nil && !pod.DeletionTimestamp.IsZero()
		if pod.Spec.NodeName != node || pod.UID == "" {
			continue
		}
		if pod.Status.Phase != corev1.PodRunning && !deleting {
			continue
		}
		owner := metav1.GetControllerOf(pod)
		if owner == nil || owner.Kind != "Sandbox" || owner.APIVersion != sandboxv1.GroupVersion.String() {
			continue
		}
		var sb sandboxv1.Sandbox
		if err := c.Get(ctx, types.NamespacedName{Namespace: pod.Namespace, Name: owner.Name}, &sb); err != nil {
			if client.IgnoreNotFound(err) != nil {
				return nil, err
			}
			continue
		}
		box := Sandbox{Namespace: sb.Namespace, Name: sb.Name, UID: string(sb.UID), PodUID: string(pod.UID), Created: sb.CreationTimestamp.Time}
		if pod.Spec.RuntimeClassName != nil {
			box.RuntimeClass = *pod.Spec.RuntimeClassName
		}
		if len(pod.Spec.Containers) == 1 {
			cpu := pod.Spec.Containers[0].Resources.Limits[corev1.ResourceCPU]
			mem := pod.Spec.Containers[0].Resources.Limits[corev1.ResourceMemory]
			box.CPUMilli, box.MemoryBytes = cpu.MilliValue(), mem.Value()
		}
		out = append(out, box)
	}
	return out, nil
}

type spool struct {
	dir     string
	events  string
	cursors string
}

func openSpool(dir string) (*spool, error) {
	if dir == "" || !filepath.IsAbs(dir) {
		return nil, fmt.Errorf("usage spool dir must be absolute, got %q", dir)
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	return &spool{dir: dir, events: filepath.Join(dir, "events.jsonl"), cursors: filepath.Join(dir, "cursors.json")}, nil
}
func (s *spool) append(body []byte) error {
	if bytes.Contains(body, []byte{'\n'}) {
		return fmt.Errorf("usage event contains a newline")
	}
	f, err := os.OpenFile(s.events, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o644)
	if err != nil {
		return err
	}
	_, writeErr := f.Write(append(append([]byte{}, body...), '\n'))
	return finish(f, writeErr)
}
func (s *spool) pending() ([][]byte, error) {
	raw, err := os.ReadFile(s.events)
	if os.IsNotExist(err) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var out [][]byte
	for _, line := range bytes.Split(raw, []byte{'\n'}) {
		if len(line) > 0 {
			out = append(out, append([]byte{}, line...))
		}
	}
	return out, nil
}
func (s *spool) drop(body []byte) error {
	raw, err := os.ReadFile(s.events)
	if os.IsNotExist(err) {
		return nil
	}
	if err != nil {
		return err
	}
	var kept []byte
	for _, line := range bytes.Split(raw, []byte{'\n'}) {
		if len(line) == 0 || bytes.Equal(line, body) {
			continue
		}
		kept = append(kept, line...)
		kept = append(kept, '\n')
	}
	return os.WriteFile(s.events, kept, 0o644)
}
func (s *spool) loadCursors() (map[string]time.Time, error) {
	raw, err := os.ReadFile(s.cursors)
	if os.IsNotExist(err) {
		return map[string]time.Time{}, nil
	}
	if err != nil {
		return nil, err
	}
	var stored map[string]string
	if err := json.Unmarshal(raw, &stored); err != nil {
		return nil, fmt.Errorf("read usage cursors: %w", err)
	}
	out := make(map[string]time.Time, len(stored))
	for uid, text := range stored {
		at, err := time.Parse(timeLayout, text)
		if err != nil {
			return nil, fmt.Errorf("usage mark %s: %w", uid, err)
		}
		out[uid] = at
	}
	return out, nil
}
func (s *spool) storeCursors(seen map[string]time.Time) error {
	stored := make(map[string]string, len(seen))
	for uid, at := range seen {
		stored[uid] = stamp(at)
	}
	raw, err := json.Marshal(stored)
	if err != nil {
		return err
	}
	return os.WriteFile(s.cursors, raw, 0o644)
}
func finish(f *os.File, err error) error {
	if syncErr := f.Sync(); err == nil {
		err = syncErr
	}
	if closeErr := f.Close(); err == nil {
		err = closeErr
	}
	return err
}
