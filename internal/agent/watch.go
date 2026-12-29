// Copyright 2026 Katakate. Licensed under the Apache License, Version 2.0.
package agent

import (
	"fmt"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/fields"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

func CacheForNode(nodeName string, kinds ...client.Object) (cache.Options, error) {
	if nodeName == "" {
		return cache.Options{}, fmt.Errorf("node name is required")
	}
	sel := fields.OneTermEqualSelector("spec.nodeName", nodeName)
	by := map[client.Object]cache.ByObject{
		&corev1.Pod{}: {Field: sel},
	}
	for _, kind := range kinds {
		if kind == nil {
			return cache.Options{}, fmt.Errorf("node cache kind is nil")
		}
		by[kind] = cache.ByObject{Field: sel}
	}
	return cache.Options{ByObject: by, ReaderFailOnMissingInformer: true}, nil
}
