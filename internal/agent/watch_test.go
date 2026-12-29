// Copyright 2026 Katakate. Licensed under the Apache License, Version 2.0.

package agent

import (
	"reflect"
	"testing"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/fields"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"

	k7v1 "github.com/Katakate/k7/api/v1alpha1"
)

func TestCacheForNodeRefusesEmptyName(t *testing.T) {
	if _, err := CacheForNode(""); err == nil {
		t.Fatal("empty node name must fail")
	}
}

func TestCacheForNodeSelectsThisNode(t *testing.T) {
	opts, err := CacheForNode("node-a", &k7v1.SandboxRuntime{})
	if err != nil {
		t.Fatal(err)
	}
	want := fields.OneTermEqualSelector("spec.nodeName", "node-a").String()
	if got := fieldFor(&opts, &corev1.Pod{}); got != want {
		t.Fatalf("pod selector %q", got)
	}
	if got := fieldFor(&opts, &k7v1.SandboxRuntime{}); got != want {
		t.Fatalf("runtime selector %q", got)
	}
}

func fieldFor(opts *cache.Options, obj client.Object) string {
	for key, cfg := range opts.ByObject {
		if reflect.TypeOf(key) == reflect.TypeOf(obj) && cfg.Field != nil {
			return cfg.Field.String()
		}
	}
	return ""
}
