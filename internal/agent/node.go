// Copyright 2026 Katakate. Licensed under the Apache License, Version 2.0.
package agent

import "context"

const (
	ComponentLabel             = "app.kubernetes.io/component"
	NodeAgentComponent         = "node-agent"
	CapabilityReportAnnotation = Domain + "/capabilities"
	PodNodeIndex               = "spec.nodeName"
)

type nodeKey struct{}

func SameNode(process, object string) bool {
	if process == "" {
		return object != ""
	}
	return object == process
}
func ExecNode(process, object string) string {
	if process != "" {
		return process
	}
	return object
}
func WithNode(ctx context.Context, node string) context.Context {
	return context.WithValue(ctx, nodeKey{}, node)
}
func NodeOf(ctx context.Context) string                     { node, _ := ctx.Value(nodeKey{}).(string); return node }
func ActingNode(process string, ctx context.Context) string { return ExecNode(process, NodeOf(ctx)) }
