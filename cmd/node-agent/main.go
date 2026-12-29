// Copyright 2026 Katakate. Licensed under the Apache License, Version 2.0.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	k7v1 "github.com/Katakate/k7/api/v1alpha1"
	"github.com/Katakate/k7/internal/agent"
	driverclient "github.com/Katakate/k7/internal/driver/client"
	"github.com/Katakate/k7/internal/driverapi"
	"github.com/Katakate/k7/internal/nodeexec"
	"github.com/Katakate/k7/internal/usage"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"net"
	"net/http"
	"os"
	"os/signal"
	sandboxv1 "sigs.k8s.io/agent-sandbox/api/v1beta1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"
	"strings"
	"sync/atomic"
	"syscall"
	"time"
)

type config struct {
	nodeName     string
	clusterName  string
	socket       string
	dialWait     time.Duration
	interval     time.Duration
	health       string
	usageEvery   time.Duration
	usageSpool   string
	usageSink    string
	usageTimeout time.Duration
	usageBatch   bool
	headersFile  string
	headersKey   string
	dataRoot     string
}

func parseFlags(args []string) (config, error) {
	fs := flag.NewFlagSet("k7-node-agent", flag.ContinueOnError)
	fs.SetOutput(os.Stderr)
	nodeName := fs.String("node-name", "", "name of the node this process runs on")
	socket := fs.String("driver-socket", "", "absolute path of the driver Unix socket")
	dialRaw := fs.String("driver-dial-timeout", "", "how long startup waits for GetCapabilities, for example 30s")
	interval := fs.String("sync-interval", "", "how often to re-read GetCapabilities, for example 10s")
	health := fs.String("health-probe-bind-address", "", "health listen address, for example 0.0.0.0:8084")
	clusterName := fs.String("cluster-name", "", "name of this cluster, recorded on usage events")
	usageEvery := fs.String("usage-sample-interval", "", "how often to sample usage, for example 15s")
	usageSpool := fs.String("usage-spool-dir", "", "absolute directory for the usage event spool")
	usageSink := fs.String("usage-sink-url", "", "CloudEvents HTTP sink, for example http://127.0.0.1:9")
	usageTimeout := fs.String("usage-sink-timeout", "", "how long one sink post may take, for example 1s")
	usageBatch := fs.Bool("usage-sink-batch", false, "post CloudEvents as application/cloudevents-batch+json")
	headersFile := fs.String("usage-headers-file", "", "directory of metering header files from Secret k7-metering-headers")
	headersKey := fs.String("usage-headers-key", "", "Secret key whose JSON object is the HTTP headers")
	dataRoot := fs.String("data-root", "", "absolute directory the agent may read and write for a node task")
	if err := fs.Parse(args); err != nil {
		return config{}, err
	}
	if *nodeName == "" || *clusterName == "" || *socket == "" || *dialRaw == "" || *interval == "" || *health == "" || *usageEvery == "" || *usageSpool == "" || *usageSink == "" || *usageTimeout == "" || *dataRoot == "" {
		return config{}, errors.New("node-name, cluster-name, driver-socket, driver-dial-timeout, sync-interval, health-probe-bind-address, usage-sample-interval, usage-spool-dir, usage-sink-url, usage-sink-timeout, and data-root are required")
	}
	if !strings.HasPrefix(*dataRoot, "/") {
		return config{}, fmt.Errorf("data-root must be an absolute path, got %q", *dataRoot)
	}
	if !strings.HasPrefix(*usageSpool, "/") {
		return config{}, fmt.Errorf("usage-spool-dir must be an absolute path, got %q", *usageSpool)
	}
	dialBudget, err := time.ParseDuration(*dialRaw)
	if err != nil {
		return config{}, fmt.Errorf("driver-dial-timeout: %w", err)
	}
	if dialBudget <= 0 {
		return config{}, fmt.Errorf("driver-dial-timeout must be positive, got %s", dialBudget)
	}
	every, err := time.ParseDuration(*interval)
	if err != nil {
		return config{}, fmt.Errorf("sync-interval: %w", err)
	}
	if every <= 0 {
		return config{}, fmt.Errorf("sync-interval must be positive, got %s", every)
	}
	sampleEvery, err := time.ParseDuration(*usageEvery)
	if err != nil {
		return config{}, fmt.Errorf("usage-sample-interval: %w", err)
	}
	if sampleEvery <= 0 {
		return config{}, fmt.Errorf("usage-sample-interval must be positive, got %s", sampleEvery)
	}
	sinkTimeout, err := time.ParseDuration(*usageTimeout)
	if err != nil {
		return config{}, fmt.Errorf("usage-sink-timeout: %w", err)
	}
	if sinkTimeout <= 0 {
		return config{}, fmt.Errorf("usage-sink-timeout must be positive, got %s", sinkTimeout)
	}
	if *usageBatch && (*headersFile == "" || *headersKey == "") {
		return config{}, errors.New("usage-sink-batch requires usage-headers-file and usage-headers-key")
	}
	if !*usageBatch && (*headersFile != "" || *headersKey != "") {
		return config{}, errors.New("usage-headers-file and usage-headers-key require usage-sink-batch")
	}
	if *headersFile != "" && !strings.HasPrefix(*headersFile, "/") {
		return config{}, fmt.Errorf("usage-headers-file must be an absolute path, got %q", *headersFile)
	}
	return config{
		nodeName: *nodeName, clusterName: *clusterName, socket: *socket,
		dialWait: dialBudget, interval: every, health: *health,
		usageEvery: sampleEvery, usageSpool: *usageSpool, usageSink: *usageSink, usageTimeout: sinkTimeout,
		usageBatch: *usageBatch, headersFile: *headersFile, headersKey: *headersKey,
		dataRoot: *dataRoot,
	}, nil
}
func main() {
	cfg, err := parseFlags(os.Args[1:])
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(2)
	}
	ctrl.SetLogger(zap.New(zap.UseFlagOptions(&zap.Options{Development: false})))
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, cfg); err != nil && !errors.Is(err, context.Canceled) {
		ctrl.Log.Error(err, "node agent stopped")
		os.Exit(1)
	}
}
func run(ctx context.Context, cfg config) error {
	scheme := runtime.NewScheme()
	if err := clientgoscheme.AddToScheme(scheme); err != nil {
		return fmt.Errorf("scheme: %w", err)
	}
	if err := k7v1.AddToScheme(scheme); err != nil {
		return fmt.Errorf("scheme: %w", err)
	}
	if err := sandboxv1.AddToScheme(scheme); err != nil {
		return fmt.Errorf("scheme: %w", err)
	}
	rest, err := ctrl.GetConfig()
	if err != nil {
		return fmt.Errorf("kubeconfig: %w", err)
	}
	driver, err := driverclient.Dial(cfg.socket)
	if err != nil {
		return err
	}
	defer func() {
		if err := driver.Close(); err != nil {
			ctrl.Log.Error(err, "close driver client")
		}
	}()
	var ready atomic.Bool
	healthErr := make(chan error, 1)
	metrics := usage.NewMetrics()
	srv, err := serveHealth(cfg.health, &ready, metrics.Handler(), healthErr)
	if err != nil {
		return err
	}
	defer shutdownHealth(srv)
	if err := waitForDriver(ctx, driver, cfg.dialWait); err != nil {
		return err
	}
	token, err := os.ReadFile("/var/run/secrets/kubernetes.io/serviceaccount/token")
	if err != nil {
		return fmt.Errorf("service account token: %w", err)
	}
	claimed, err := agent.NodeNameFromToken(string(token))
	if err != nil {
		return err
	}
	if claimed != cfg.nodeName {
		return fmt.Errorf("service account token node %q is not %q; ServiceAccountTokenPodNodeInfo is required", claimed, cfg.nodeName)
	}
	if err := prepareDataRoot(cfg.dataRoot, os.Chmod); err != nil {
		return fmt.Errorf("data root: %w", err)
	}
	nsb, err := os.ReadFile("/var/run/secrets/kubernetes.io/serviceaccount/namespace")
	ns := strings.TrimSpace(string(nsb))
	if err != nil || ns == "" {
		return fmt.Errorf("service account namespace %q: %v", ns, err)
	}
	cacheOpts, err := agent.CacheForNode(cfg.nodeName, &k7v1.NodeTask{})
	if err != nil {
		return err
	}
	cacheOpts.DefaultNamespaces = map[string]cache.Config{ns: {}}
	mgr, err := ctrl.NewManager(rest, ctrl.Options{
		Scheme:                 scheme,
		Cache:                  cacheOpts,
		Metrics:                metricsserver.Options{BindAddress: "0"},
		HealthProbeBindAddress: "0",
		LeaderElection:         false,
	})
	if err != nil {
		return fmt.Errorf("start manager: %w", err)
	}
	if _, err := mgr.GetCache().GetInformer(ctx, &corev1.Pod{}); err != nil {
		return fmt.Errorf("watch pods: %w", err)
	}
	if err := (&nodeexec.Executor{
		Client: mgr.GetClient(), API: mgr.GetAPIReader(), Driver: driver, Node: cfg.nodeName, Root: cfg.dataRoot, Timeout: cfg.interval,
	}).SetupWithManager(mgr); err != nil {
		return fmt.Errorf("setup node executor: %w", err)
	}
	if err := mgr.Add(&capabilityPublisher{
		client: mgr.GetClient(), driver: driver, nodeName: cfg.nodeName, interval: cfg.interval, ready: &ready,
	}); err != nil {
		return fmt.Errorf("setup capability publisher: %w", err)
	}
	sampler, err := usage.New(usage.Config{
		Cluster: cfg.clusterName, Node: cfg.nodeName, SpoolDir: cfg.usageSpool, SinkURL: cfg.usageSink,
		Batch: cfg.usageBatch, HeadersFile: cfg.headersFile, HeadersKey: cfg.headersKey,
		Interval: cfg.usageEvery, SinkTimeout: cfg.usageTimeout, Metrics: metrics, Log: ctrl.Log, Driver: driver,
	})
	if err != nil {
		return err
	}
	if err := mgr.Add(&usageLoop{
		reader: mgr.GetAPIReader(), sampler: sampler, node: cfg.nodeName, interval: cfg.usageEvery,
	}); err != nil {
		return fmt.Errorf("setup usage sampler: %w", err)
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	go func() {
		select {
		case <-ctx.Done():
		case err := <-healthErr:
			ctrl.Log.Error(err, "health server")
			cancel()
		}
	}()
	if err := mgr.Start(ctx); err != nil {
		return fmt.Errorf("manager: %w", err)
	}
	return nil
}

type capabilityPublisher struct {
	client   client.Client
	driver   *driverclient.Client
	nodeName string
	interval time.Duration
	ready    *atomic.Bool
}

func (p *capabilityPublisher) Start(ctx context.Context) error {
	ticker := time.NewTicker(p.interval)
	defer ticker.Stop()
	logged := false
	for {
		changed, resp, err := readAndPublish(ctx, p.client, p.driver, p.nodeName, p.interval)
		if err != nil {
			p.ready.Store(false)
			ctrl.Log.Error(err, "publish capabilities")
		} else {
			p.ready.Store(true)
			if changed || !logged {
				for _, rt := range resp.GetRuntimes() {
					ctrl.Log.Info("GetCapabilities ok", "node", p.nodeName, "runtimeClass", rt.GetRuntimeClass(), "cpuPool", rt.GetCpuPool(), "capabilities", rt.GetCapabilities())
				}
				logged = true
			}
		}
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
		}
	}
}
func readAndPublish(ctx context.Context, c client.Client, driver *driverclient.Client, nodeName string, timeout time.Duration) (bool, *driverapi.GetCapabilitiesResponse, error) {
	callCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	resp, err := driver.GetCapabilities(callCtx)
	if err != nil {
		return false, nil, err
	}
	changed, err := agent.WriteReport(ctx, c, nodeName, resp)
	if err != nil {
		return false, nil, err
	}
	return changed, resp, nil
}
func waitForDriver(ctx context.Context, driver *driverclient.Client, dialWait time.Duration) error {
	deadline := time.Now().Add(dialWait)
	var last error
	for {
		callCtx, cancel := context.WithTimeout(ctx, time.Second)
		resp, err := driver.GetCapabilities(callCtx)
		cancel()
		if err == nil {
			if _, err = agent.LabelsFromRuntimes(resp.GetRuntimes()); err == nil {
				return nil
			}
		}
		last = err
		if time.Now().After(deadline) || ctx.Err() != nil {
			if ctx.Err() != nil {
				return fmt.Errorf("driver GetCapabilities: %w", ctx.Err())
			}
			return fmt.Errorf("driver GetCapabilities within %s: %w", dialWait, last)
		}
		timer := time.NewTimer(200 * time.Millisecond)
		select {
		case <-ctx.Done():
			timer.Stop()
			return fmt.Errorf("driver GetCapabilities: %w", ctx.Err())
		case <-timer.C:
		}
	}
}

type usageLoop struct {
	reader   client.Reader
	sampler  *usage.Sampler
	node     string
	interval time.Duration
}

func (u *usageLoop) Start(ctx context.Context) error {
	ticker := time.NewTicker(u.interval)
	defer ticker.Stop()
	for {
		boxes, err := usage.List(ctx, u.reader, u.node)
		if err != nil {
			ctrl.Log.Error(err, "list sandboxes for usage")
		} else {
			u.sampler.Sample(ctx, boxes)
		}
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
		}
	}
}
func serveHealth(addr string, ready *atomic.Bool, metrics http.Handler, errCh chan<- error) (*http.Server, error) {
	mux := http.NewServeMux()
	writeOK := func(w http.ResponseWriter) {
		w.WriteHeader(http.StatusOK)
		if _, err := w.Write([]byte("ok\n")); err != nil {
			return
		}
	}
	mux.Handle("/metrics", metrics)
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) {
		writeOK(w)
	})
	mux.HandleFunc("/readyz", func(w http.ResponseWriter, _ *http.Request) {
		if !ready.Load() {
			http.Error(w, "capabilities not published\n", http.StatusServiceUnavailable)
			return
		}
		writeOK(w)
	})
	const readHeaderTimeout = 5 * time.Second
	srv := &http.Server{Addr: addr, Handler: mux, ReadHeaderTimeout: readHeaderTimeout}
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return nil, fmt.Errorf("health listen %s: %w", addr, err)
	}
	go func() {
		err := srv.Serve(ln)
		if err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- fmt.Errorf("health server: %w", err)
		}
	}()
	return srv, nil
}

// prepareDataRoot makes the data root mode 0771 when this process owns it.
// A volume mount is owned by the kubelet, so chmod returns EPERM. The agent
// still requires that it can write the directory. k7d, another user, only enters.
func prepareDataRoot(dir string, chmod func(string, os.FileMode) error) error {
	if err := os.MkdirAll(dir, 0o770); err != nil {
		return err
	}
	if err := chmod(dir, 0o771); err == nil {
		return nil
	} else if !errors.Is(err, os.ErrPermission) {
		return err
	}
	probe, err := os.CreateTemp(dir, ".writable-")
	if err != nil {
		return err
	}
	name := probe.Name()
	if err := probe.Close(); err != nil {
		_ = os.Remove(name)
		return err
	}
	return os.Remove(name)
}

func shutdownHealth(srv *http.Server) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := srv.Shutdown(ctx); err != nil {
		ctrl.Log.Error(err, "shut down health server")
	}
}
