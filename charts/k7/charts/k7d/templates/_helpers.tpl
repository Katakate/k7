{{- define "k7d.name" -}}
{{- default .Chart.Name .Values.nameOverride | trunc 63 | trimSuffix "-" }}
{{- end }}

{{- define "k7d.fullname" -}}
{{- if .Values.fullnameOverride }}
{{- .Values.fullnameOverride | trunc 63 | trimSuffix "-" }}
{{- else }}
{{- $name := default .Chart.Name .Values.nameOverride }}
{{- if contains $name .Release.Name }}
{{- .Release.Name | trunc 63 | trimSuffix "-" }}
{{- else }}
{{- printf "%s-%s" .Release.Name $name | trunc 63 | trimSuffix "-" }}
{{- end }}
{{- end }}
{{- end }}

{{- define "k7d.installer" -}}
{{- printf "%s-node-installer" (include "k7d.fullname" .) | trunc 63 | trimSuffix "-" }}
{{- end }}

{{- define "k7d.installerID" -}}
{{- printf "%s\n%s" (.Files.Get "scripts/node-installer.sh") (.Files.Get "scripts/entrypoint.sh") | sha256sum }}
{{- end }}

{{- define "k7d.labels" -}}
app.kubernetes.io/name: {{ include "k7d.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
helm.sh/chart: {{ printf "%s-%s" .Chart.Name .Chart.Version | replace "+" "_" }}
{{- end }}

{{/*
Render a RuntimeClass only when this release should own it.
An existing class with no Helm ownership, or ownership of another
release, is left alone. runtimeClass.create false skips both.
*/}}
{{- define "k7d.renderRuntimeClass" -}}
{{- $name := index . "name" -}}
{{- $root := index . "root" -}}
{{- $create := true -}}
{{- if hasKey ($root.Values.runtimeClass | default dict) "create" -}}
{{- $create = $root.Values.runtimeClass.create -}}
{{- end -}}
{{- if not $create -}}
no
{{- else -}}
{{- $found := lookup "node.k8s.io/v1" "RuntimeClass" "" $name -}}
{{- if or (not $found) (not $found.metadata) -}}
yes
{{- else -}}
{{- $ann := $found.metadata.annotations | default dict -}}
{{- $rel := index $ann "meta.helm.sh/release-name" | default "" -}}
{{- $ns := index $ann "meta.helm.sh/release-namespace" | default "" -}}
{{- if and (eq $rel $root.Release.Name) (eq $ns $root.Release.Namespace) -}}
yes
{{- else -}}
no
{{- end -}}
{{- end -}}
{{- end -}}
{{- end -}}

{{- define "k7d.image" -}}
{{- $img := printf "%s:%s" .Values.image.repository .Values.image.tag -}}
{{- if .Values.image.digest -}}
{{- printf "%s@%s" $img .Values.image.digest -}}
{{- else -}}
{{- $img -}}
{{- end -}}
{{- end }}
