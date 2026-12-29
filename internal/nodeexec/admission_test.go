// Copyright 2026 Katakate. Licensed under the Apache License, Version 2.0.

package nodeexec

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"strings"
	"testing"

	admissionregistrationv1 "k8s.io/api/admissionregistration/v1"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/serializer"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/yaml"
	"k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/envtest"

	k7v1 "github.com/Katakate/k7/api/v1alpha1"
)

func TestAdmissionRefusesATaskForAnotherNode(t *testing.T) {
	ctx := context.Background()
	s := runtime.NewScheme()
	if err := scheme.AddToScheme(s); err != nil {
		t.Fatal(err)
	}
	if err := admissionregistrationv1.AddToScheme(s); err != nil {
		t.Fatal(err)
	}
	if err := k7v1.AddToScheme(s); err != nil {
		t.Fatal(err)
	}
	env := &envtest.Environment{
		CRDDirectoryPaths:           []string{"../../charts/k7/crds"},
		ErrorIfCRDPathMissing:       true,
		DownloadBinaryAssets:        true,
		DownloadBinaryAssetsVersion: "1.32.0",
		BinaryAssetsDirectory:       "/tmp/k7-envtest",
		Scheme:                      s,
	}
	env.ControlPlane.GetAPIServer().Configure().Append("enable-admission-plugins", "ValidatingAdmissionPolicy")
	cfg, err := env.Start()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := env.Stop(); err != nil {
			t.Error(err)
		}
	})
	admin, err := client.New(cfg, client.Options{Scheme: s})
	if err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile("../../charts/k7/templates/node-agent-admission.yaml")
	if err != nil {
		t.Fatal(err)
	}
	text := strings.ReplaceAll(string(raw), `{{ required "namespace" .Values.namespace }}`, "k7-system")
	dec := yaml.NewYAMLOrJSONDecoder(strings.NewReader(text), 4096)
	codecs := serializer.NewCodecFactory(s)
	for {
		doc, err := nextDoc(dec)
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		if len(doc) == 0 {
			continue
		}
		obj, _, err := codecs.UniversalDeserializer().Decode(doc, nil, nil)
		if err != nil {
			t.Fatal(err)
		}
		if err := admin.Create(ctx, obj.(client.Object)); err != nil {
			t.Fatal(err)
		}
	}
	if err := admin.Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "k7-system"}}); err != nil {
		t.Fatal(err)
	}
	if err := admin.Create(ctx, &rbacv1.Role{
		ObjectMeta: metav1.ObjectMeta{Name: "k7-controller", Namespace: "k7-system"},
		Rules:      []rbacv1.PolicyRule{{APIGroups: []string{"k7.katakate.org"}, Resources: []string{"nodetasks"}, Verbs: []string{"create", "get", "delete"}}},
	}); err != nil {
		t.Fatal(err)
	}
	if err := admin.Create(ctx, &rbacv1.RoleBinding{
		ObjectMeta: metav1.ObjectMeta{Name: "k7-controller", Namespace: "k7-system"},
		RoleRef:    rbacv1.RoleRef{APIGroup: "rbac.authorization.k8s.io", Kind: "Role", Name: "k7-controller"},
		Subjects:   []rbacv1.Subject{{Kind: "ServiceAccount", Name: "k7-controller", Namespace: "k7-system"}},
	}); err != nil {
		t.Fatal(err)
	}
	if err := admin.Create(ctx, &rbacv1.Role{
		ObjectMeta: metav1.ObjectMeta{Name: "k7-node-agent", Namespace: "k7-system"},
		Rules: []rbacv1.PolicyRule{
			{APIGroups: []string{"k7.katakate.org"}, Resources: []string{"nodetasks"}, Verbs: []string{"get"}},
			{APIGroups: []string{"k7.katakate.org"}, Resources: []string{"nodetasks/status"}, Verbs: []string{"get", "update", "patch"}},
		},
	}); err != nil {
		t.Fatal(err)
	}
	if err := admin.Create(ctx, &rbacv1.RoleBinding{
		ObjectMeta: metav1.ObjectMeta{Name: "k7-node-agent", Namespace: "k7-system"},
		RoleRef:    rbacv1.RoleRef{APIGroup: "rbac.authorization.k8s.io", Kind: "Role", Name: "k7-node-agent"},
		Subjects:   []rbacv1.Subject{{Kind: "ServiceAccount", Name: "k7-node-agent", Namespace: "k7-system"}},
	}); err != nil {
		t.Fatal(err)
	}
	ctrl, err := client.New(impersonate(cfg, "system:serviceaccount:k7-system:k7-controller", nil), client.Options{Scheme: s})
	if err != nil {
		t.Fatal(err)
	}
	task := &k7v1.NodeTask{ObjectMeta: metav1.ObjectMeta{Name: "other-node", Namespace: "k7-system"}, Spec: k7v1.NodeTaskSpec{NodeName: "node-a", Op: "pause"}}
	if err := ctrl.Create(ctx, task); err != nil {
		t.Fatal(err)
	}
	agent, err := client.New(impersonate(cfg, "system:serviceaccount:k7-system:k7-node-agent", map[string][]string{
		"authentication.kubernetes.io/node-name": {"node-b"},
	}), client.Options{Scheme: s})
	if err != nil {
		t.Fatal(err)
	}
	var got k7v1.NodeTask
	if err := agent.Get(ctx, types.NamespacedName{Namespace: "k7-system", Name: task.Name}, &got); err != nil {
		t.Fatal(err)
	}
	got.Status.Complete = true
	err = agent.Status().Update(ctx, &got)
	if statusCode(err) != 422 || !strings.Contains(err.Error(), "own node") {
		t.Fatalf("code %d node B writing node A's task: %v", statusCode(err), err)
	}
	same, err := client.New(impersonate(cfg, "system:serviceaccount:k7-system:k7-node-agent", map[string][]string{
		"authentication.kubernetes.io/node-name": {"node-a"},
	}), client.Options{Scheme: s})
	if err != nil {
		t.Fatal(err)
	}
	if err := same.Get(ctx, types.NamespacedName{Namespace: "k7-system", Name: task.Name}, &got); err != nil {
		t.Fatal(err)
	}
	got.Status.Complete = true
	if err := same.Status().Update(ctx, &got); err != nil {
		t.Fatal(err)
	}
}

func statusCode(err error) int32 {
	var status apierrors.APIStatus
	if !errors.As(err, &status) {
		return 0
	}
	return status.Status().Code
}

func impersonate(cfg *rest.Config, user string, extra map[string][]string) *rest.Config {
	out := rest.CopyConfig(cfg)
	out.Impersonate = rest.ImpersonationConfig{UserName: user, Extra: extra}
	return out
}

func nextDoc(dec *yaml.YAMLOrJSONDecoder) ([]byte, error) {
	var raw map[string]any
	if err := dec.Decode(&raw); err != nil {
		return nil, err
	}
	if len(raw) == 0 {
		return nil, nil
	}
	return json.Marshal(raw)
}
