// Copyright 2026 Katakate. Licensed under the Apache License, Version 2.0.
package usage

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/go-logr/logr"

	"github.com/Katakate/k7/internal/driver/client"
)

func TestHTTPSinkPostsBatchToUsageEvents(t *testing.T) {
	var gotPath, gotType, gotAuth string
	var gotBody []byte
	sink := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotPath = r.URL.Path
		gotType = r.Header.Get("Content-Type")
		gotAuth = r.Header.Get("Authorization")
		body, err := io.ReadAll(r.Body)
		if err != nil {
			t.Error(err)
		}
		gotBody = body
		w.WriteHeader(http.StatusNoContent)
	}))
	t.Cleanup(sink.Close)
	dir := t.TempDir()
	headers := t.TempDir()
	if err := os.WriteFile(filepath.Join(headers, "platform"), []byte(`{"Authorization":"Bearer test-token"}`), 0o600); err != nil {
		t.Fatal(err)
	}
	url, err := EventsURL(sink.URL)
	if err != nil {
		t.Fatal(err)
	}
	s, err := New(Config{
		Cluster: "k7", Node: "node-a", SpoolDir: dir, SinkURL: url, Batch: true,
		HeadersFile: headers, HeadersKey: "platform",
		Interval: time.Second, SinkTimeout: time.Second, Metrics: NewMetrics(), Log: logr.Discard(),
		Driver: &stubUsage{readings: []client.UsageReading{running(3)}},
	})
	if err != nil {
		t.Fatal(err)
	}
	box := sized("matched", "uid-a")
	start := time.Date(2026, 11, 28, 18, 0, 0, 0, time.UTC)
	s.now = func() time.Time { return start }
	s.Sample(context.Background(), []Sandbox{box})
	if gotPath != usageEventsPath {
		t.Fatalf("path %s", gotPath)
	}
	if gotType != batchContentType {
		t.Fatalf("content type %s", gotType)
	}
	if gotAuth != "Bearer test-token" {
		t.Fatalf("authorization %s", gotAuth)
	}
	var events []map[string]any
	if err := json.Unmarshal(gotBody, &events); err != nil {
		t.Fatal(err)
	}
	if len(events) != 1 || events[0]["type"] != eventType {
		t.Fatalf("batch: %s", gotBody)
	}
}

func TestHTTPSinkRefusesMissingHeaders(t *testing.T) {
	url, err := EventsURL("http://127.0.0.1:9")
	if err != nil {
		t.Fatal(err)
	}
	_, err = New(Config{
		Cluster: "k7", Node: "node-a", SpoolDir: t.TempDir(), SinkURL: url, Batch: true,
		HeadersFile: t.TempDir(), HeadersKey: "platform",
		Interval: time.Second, SinkTimeout: time.Second, Metrics: NewMetrics(), Log: logr.Discard(),
		Driver: &stubUsage{},
	})
	if err == nil {
		t.Fatal("missing headers file must fail")
	}
}

func TestHTTPSinkRefusesBatchURLWithoutEventsPath(t *testing.T) {
	headers := t.TempDir()
	if err := os.WriteFile(filepath.Join(headers, "platform"), []byte(`{"Authorization":"Bearer test-token"}`), 0o600); err != nil {
		t.Fatal(err)
	}
	_, err := New(Config{
		Cluster: "k7", Node: "node-a", SpoolDir: t.TempDir(), SinkURL: "http://127.0.0.1:9", Batch: true,
		HeadersFile: headers, HeadersKey: "platform",
		Interval: time.Second, SinkTimeout: time.Second, Metrics: NewMetrics(), Log: logr.Discard(),
		Driver: &stubUsage{},
	})
	if err == nil {
		t.Fatal("batch sink without /v1/usage/events must fail")
	}
}

func TestEventsURLAppendsUsageEvents(t *testing.T) {
	got, err := EventsURL("http://platform.example:8080/")
	if err != nil {
		t.Fatal(err)
	}
	if got != "http://platform.example:8080/v1/usage/events" {
		t.Fatalf("url %s", got)
	}
}

func EventsURL(base string) (string, error) {
	base = strings.TrimRight(base, "/")
	if base == "" {
		return "", fmt.Errorf("usage sink url is empty")
	}
	if strings.HasSuffix(base, usageEventsPath) {
		return base, nil
	}
	return base + usageEventsPath, nil
}
