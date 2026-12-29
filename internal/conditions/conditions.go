// Copyright 2026 Katakate. Licensed under the Apache License, Version 2.0.
package conditions

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"slices"
)

func Set(list []metav1.Condition, cond metav1.Condition) []metav1.Condition {
	for i := range list {
		if list[i].Type != cond.Type {
			continue
		}
		if list[i].Status == cond.Status && list[i].Reason == cond.Reason && list[i].Message == cond.Message && list[i].ObservedGeneration == cond.ObservedGeneration {
			return list
		}
		cond.LastTransitionTime = metav1.Now()
		out := slices.Clone(list)
		out[i] = cond
		return out
	}
	cond.LastTransitionTime = metav1.Now()
	return append(slices.Clone(list), cond)
}
