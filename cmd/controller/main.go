// Copyright 2026 Katakate. Licensed under the Apache License, Version 2.0.
package main

import (
	"context"
	"flag"
	"fmt"
	k7v1 "github.com/Katakate/k7/api/v1alpha1"
	"github.com/Katakate/k7/internal/agent"
	"github.com/Katakate/k7/internal/controller/egress"
	"github.com/Katakate/k7/internal/controller/fork"
	"github.com/Katakate/k7/internal/controller/pause"
	"github.com/Katakate/k7/internal/controller/placement"
	"github.com/Katakate/k7/internal/controller/replication"
	"github.com/Katakate/k7/internal/controller/sandboxruntime"
	"github.com/Katakate/k7/internal/controller/snapshot"
	"github.com/Katakate/k7/internal/controller/suspend"
	"github.com/Katakate/k7/internal/nodeexec"
	"github.com/Katakate/k7/internal/nodeexec/bundle"
	"github.com/Katakate/k7/internal/nodeexec/sched"
	"k8s.io/apimachinery/pkg/runtime"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	toolscache "k8s.io/client-go/tools/cache"
	"os"
	"path/filepath"
	sandboxv1 "sigs.k8s.io/agent-sandbox/api/v1beta1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/healthz"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"
	"sigs.k8s.io/controller-runtime/pkg/webhook"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"
	"time"
)

var scheme = runtime.NewScheme()

func init() {
	utilruntime.Must(clientgoscheme.AddToScheme(scheme))
	utilruntime.Must(k7v1.AddToScheme(scheme))
	utilruntime.Must(sandboxv1.AddToScheme(scheme))
}

type config struct {
	metrics         string
	health          string
	leaderElect     bool
	leaderNamespace string
	clusterName     string
	stagingDir      string
	storage         string
	rpcTimeout      time.Duration
	webhookPort     int
	webhookCertDir  string
}

func parseFlags(args []string) (config, error) {
	fs := flag.NewFlagSet("k7-controller", flag.ContinueOnError)
	fs.SetOutput(os.Stderr)
	metrics := fs.String("metrics-bind-address", "", "metrics listen address, for example 127.0.0.1:8080")
	health := fs.String("health-probe-bind-address", "", "health listen address, for example 0.0.0.0:8081")
	leader := fs.String("leader-elect", "", "true or false")
	leaderNS := fs.String("leader-election-namespace", "", "namespace used for leader election")
	clusterName := fs.String("cluster-name", "", "name of this cluster; a restore into any other name fails")
	staging := fs.String("staging-dir", "", "absolute staging directory on the node that executes a driver call")
	storage := fs.String("object-storage", "", "where the drivers store bundles, for example s3://bucket/prefix; empty when they have no object storage")
	rpc := fs.String("rpc-timeout", "", "how long one driver call may take, for example 10s")
	webhookPort := fs.Int("webhook-port", 0, "port of the validating webhook")
	webhookCert := fs.String("webhook-cert-dir", "", "absolute directory containing tls.crt and tls.key")
	if err := fs.Parse(args); err != nil {
		return config{}, err
	}
	if *metrics == "" || *health == "" || *leader == "" || *leaderNS == "" || *clusterName == "" || *staging == "" || *rpc == "" || *webhookCert == "" || *webhookPort == 0 {
		return config{}, fmt.Errorf("metrics-bind-address, health-probe-bind-address, leader-elect, leader-election-namespace, cluster-name, staging-dir, rpc-timeout, webhook-port, and webhook-cert-dir are required")
	}
	if *webhookPort < 1 || *webhookPort > 65535 {
		return config{}, fmt.Errorf("webhook-port must be 1-65535, got %d", *webhookPort)
	}
	if !filepath.IsAbs(*webhookCert) {
		return config{}, fmt.Errorf("webhook-cert-dir must be an absolute path, got %q", *webhookCert)
	}
	if !filepath.IsAbs(*staging) {
		return config{}, fmt.Errorf("staging-dir must be an absolute path, got %q", *staging)
	}
	rpcTimeout, err := time.ParseDuration(*rpc)
	if err != nil {
		return config{}, fmt.Errorf("rpc-timeout: %w", err)
	}
	if rpcTimeout <= 0 {
		return config{}, fmt.Errorf("rpc-timeout must be positive, got %s", rpcTimeout)
	}
	var elect bool
	switch *leader {
	case "true":
		elect = true
	case "false":
		elect = false
	default:
		return config{}, fmt.Errorf("leader-elect must be true or false, got %q", *leader)
	}
	return config{
		metrics:         *metrics,
		health:          *health,
		leaderElect:     elect,
		leaderNamespace: *leaderNS,
		clusterName:     *clusterName,
		stagingDir:      *staging,
		storage:         *storage,
		rpcTimeout:      rpcTimeout,
		webhookPort:     *webhookPort,
		webhookCertDir:  *webhookCert,
	}, nil
}
func main() {
	cfg, err := parseFlags(os.Args[1:])
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(2)
	}
	ctrl.SetLogger(zap.New(zap.UseFlagOptions(&zap.Options{Development: false})))
	if err := run(context.Background(), cfg); err != nil {
		ctrl.Log.Error(err, "controller stopped")
		os.Exit(1)
	}
}
func run(ctx context.Context, cfg config) error {
	rest, err := ctrl.GetConfig()
	if err != nil {
		return fmt.Errorf("kubeconfig: %w", err)
	}
	for _, name := range []string{"tls.crt", "tls.key"} {
		if _, err := os.Stat(filepath.Join(cfg.webhookCertDir, name)); err != nil {
			return fmt.Errorf("webhook certificate %s: %w", name, err)
		}
	}
	mgr, err := ctrl.NewManager(rest, ctrl.Options{
		Scheme: scheme,
		Metrics: metricsserver.Options{
			BindAddress: cfg.metrics,
		},
		HealthProbeBindAddress:  cfg.health,
		LeaderElection:          cfg.leaderElect,
		LeaderElectionID:        "k7-controller.k7.katakate.org",
		LeaderElectionNamespace: cfg.leaderNamespace,
		WebhookServer: webhook.NewServer(webhook.Options{
			Port:    cfg.webhookPort,
			CertDir: cfg.webhookCertDir,
		}),
	})
	if err != nil {
		return fmt.Errorf("start manager: %w", err)
	}
	if err := (&sandboxruntime.Reconciler{
		Client: mgr.GetClient(),
		Scheme: mgr.GetScheme(),
	}).SetupWithManager(mgr); err != nil {
		return fmt.Errorf("setup sandboxruntime controller: %w", err)
	}
	if err := (&placement.Reconciler{Client: mgr.GetClient()}).SetupWithManager(mgr); err != nil {
		return fmt.Errorf("setup placement controller: %w", err)
	}
	if err := (&placement.ForkReconciler{Client: mgr.GetClient()}).SetupWithManager(mgr); err != nil {
		return fmt.Errorf("setup fork placement controller: %w", err)
	}
	dns, err := egress.NameServer("/etc/resolv.conf")
	if err != nil {
		return fmt.Errorf("find the cluster DNS: %w", err)
	}
	if err := (&egress.Reconciler{
		Client: mgr.GetClient(),
		Scheme: mgr.GetScheme(),
		Probe:  egress.ProbeCilium(mgr.GetRESTMapper()),
		DNS:    dns,
	}).SetupWithManager(mgr); err != nil {
		return fmt.Errorf("setup egress controller: %w", err)
	}
	remote := &nodeexec.Remote{Client: mgr.GetClient(), Root: cfg.stagingDir, Changed: sched.NewBell()}
	inf, err := mgr.GetCache().GetInformer(ctx, &k7v1.NodeTask{})
	if err != nil {
		return fmt.Errorf("watch node tasks: %w", err)
	}
	if _, err = inf.AddEventHandler(toolscache.ResourceEventHandlerFuncs{
		AddFunc:    func(any) { remote.Changed.Ring() },
		UpdateFunc: func(any, any) { remote.Changed.Ring() },
	}); err != nil {
		return fmt.Errorf("watch node tasks: %w", err)
	}
	if err := (&sched.Cleaner{Client: mgr.GetClient()}).SetupWithManager(mgr); err != nil {
		return fmt.Errorf("setup node task cleaner: %w", err)
	}
	if err := (&pause.Reconciler{
		Client: mgr.GetClient(), Driver: remote, RPCTimeout: cfg.rpcTimeout,
	}).SetupWithManager(mgr); err != nil {
		return fmt.Errorf("setup pause controller: %w", err)
	}
	if err := (&snapshot.Reconciler{
		Client: mgr.GetClient(), Driver: remote, ClusterName: cfg.clusterName, Storage: cfg.storage, StagingDir: cfg.stagingDir, RPCTimeout: cfg.rpcTimeout,
	}).SetupWithManager(mgr); err != nil {
		return fmt.Errorf("setup snapshot controller: %w", err)
	}
	forker := fork.Reconciler{
		Client: mgr.GetClient(), Sandboxes: mgr.GetAPIReader(), Driver: remote, StagingDir: cfg.stagingDir, RPCTimeout: cfg.rpcTimeout,
	}
	if err := (&forker).SetupWithManager(mgr); err != nil {
		return fmt.Errorf("setup fork controller: %w", err)
	}
	if err := (&fork.GroupReconciler{Reconciler: forker}).SetupWithManager(mgr); err != nil {
		return fmt.Errorf("setup group controller: %w", err)
	}
	if err := (&replication.Reconciler{
		Client: mgr.GetClient(), Driver: remote, StagingDir: cfg.stagingDir, RPCTimeout: cfg.rpcTimeout,
	}).SetupWithManager(mgr); err != nil {
		return fmt.Errorf("setup replication controller: %w", err)
	}
	if err := (&suspend.Reconciler{
		Client: mgr.GetClient(), Scheme: mgr.GetScheme(), Driver: remote, ExportRoot: bundle.ExportRoot, RPCTimeout: cfg.rpcTimeout,
	}).SetupWithManager(mgr); err != nil {
		return fmt.Errorf("setup suspend controller: %w", err)
	}
	mgr.GetWebhookServer().Register(suspend.WebhookPath, admission.WithValidator(scheme, &suspend.Validator{Client: mgr.GetClient()}))
	mgr.GetWebhookServer().Register(egress.StartGatePath, &webhook.Admission{Handler: &egress.StartGate{Reader: mgr.GetAPIReader()}})
	if err := (&agent.LabelSync{Client: mgr.GetClient()}).SetupWithManager(mgr); err != nil {
		return fmt.Errorf("setup node label controller: %w", err)
	}
	if err := mgr.AddHealthzCheck("healthz", healthz.Ping); err != nil {
		return fmt.Errorf("healthz: %w", err)
	}
	if err := mgr.AddReadyzCheck("readyz", healthz.Ping); err != nil {
		return fmt.Errorf("readyz: %w", err)
	}
	if err := mgr.Start(ctx); err != nil {
		return fmt.Errorf("manager: %w", err)
	}
	return nil
}
