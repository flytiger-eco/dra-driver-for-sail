{{/* Copyright 2026 flytiger. SPDX-License-Identifier: Apache-2.0 */}}
{{/*
Chart name.
*/}}
{{- define "dra-driver-for-sail.name" -}}
{{- default .Chart.Name .Values.nameOverride | trunc 63 | trimSuffix "-" }}
{{- end }}

{{/*
Release-scoped resource name.
*/}}
{{- define "dra-driver-for-sail.fullname" -}}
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

{{/*
Chart label.
*/}}
{{- define "dra-driver-for-sail.chart" -}}
{{- printf "%s-%s" .Chart.Name .Chart.Version | replace "+" "_" | trunc 63 | trimSuffix "-" }}
{{- end }}

{{/*
Common labels.
*/}}
{{- define "dra-driver-for-sail.labels" -}}
helm.sh/chart: {{ include "dra-driver-for-sail.chart" . }}
{{ include "dra-driver-for-sail.selectorLabels" . }}
{{- if .Chart.AppVersion }}
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
{{- end }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
{{- end }}

{{/*
Common selector labels.
*/}}
{{- define "dra-driver-for-sail.selectorLabels" -}}
app.kubernetes.io/name: {{ include "dra-driver-for-sail.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
{{- end }}

{{/*
Controller component name.
*/}}
{{- define "dra-driver-for-sail.controllerName" -}}
{{- printf "%s-controller" (include "dra-driver-for-sail.fullname" . | trunc 52 | trimSuffix "-") }}
{{- end }}

{{/*
Kubelet plugin component name.
*/}}
{{- define "dra-driver-for-sail.kubeletPluginName" -}}
{{- printf "%s-kubelet-plugin" (include "dra-driver-for-sail.fullname" . | trunc 48 | trimSuffix "-") }}
{{- end }}

{{/*
Image reference from an image values object.
*/}}
{{- define "dra-driver-for-sail.imageReference" -}}
{{- if .image.digest }}
{{- printf "%s@%s" .image.repository .image.digest }}
{{- else }}
{{- printf "%s:%s" .image.repository (default .appVersion .image.tag) }}
{{- end }}
{{- end }}

{{/*
Controller image reference.
*/}}
{{- define "dra-driver-for-sail.controllerImage" -}}
{{- include "dra-driver-for-sail.imageReference" (dict "image" .Values.controller.image "appVersion" .Chart.AppVersion) }}
{{- end }}

{{/*
Kubelet plugin image reference.
*/}}
{{- define "dra-driver-for-sail.kubeletPluginImage" -}}
{{- include "dra-driver-for-sail.imageReference" (dict "image" .Values.kubeletPlugin.image "appVersion" .Chart.AppVersion) }}
{{- end }}

{{/*
Stack-level node placement contract.

An umbrella chart may set global.nodeSelector (map) and
global.nodeAffinity.matchExpressions (list); Helm propagates them to every
subchart as .Values.global. Final placement = global ∧ local: globals merge
in and local values win key conflicts. ignoreGlobalNodePlacement=true opts the
component out of the globals entirely. Both helpers take a dict of
{root, local} so each workload (controller / kubeletPlugin) merges its own
section.
*/}}

{{- define "dra-driver-for-sail.stackNodeSelector" -}}
{{- $root := .root -}}
{{- $local := .local | default dict -}}
{{- $global := dict -}}
{{- if and (not $root.Values.ignoreGlobalNodePlacement) $root.Values.global -}}
{{- $global = $root.Values.global.nodeSelector | default dict -}}
{{- end -}}
{{- $merged := mergeOverwrite (deepCopy $global) $local -}}
{{- if $merged }}{{ toYaml $merged }}{{ end -}}
{{- end -}}

{{- define "dra-driver-for-sail.stackAffinity" -}}
{{- $root := .root -}}
{{- $exprs := list -}}
{{- if and (not $root.Values.ignoreGlobalNodePlacement) $root.Values.global $root.Values.global.nodeAffinity -}}
{{- $exprs = $root.Values.global.nodeAffinity.matchExpressions | default list -}}
{{- end -}}
{{- $local := .local | default dict | deepCopy -}}
{{- $additional := .additional | default list -}}
{{- if or $exprs $additional -}}
{{- $all := concat $exprs $additional -}}
{{- $terms := dig "nodeAffinity" "requiredDuringSchedulingIgnoredDuringExecution" "nodeSelectorTerms" list $local -}}
{{- if $terms -}}
{{- range $term := $terms -}}
{{- $_ := set $term "matchExpressions" (concat ($term.matchExpressions | default list) $all) -}}
{{- end -}}
{{- else -}}
{{/* No local required terms: preserve any other local affinity content
     (preferred rules, anti-affinity) and only add the required section. */}}
{{- $na := dig "nodeAffinity" dict $local -}}
{{- $_ := set $na "requiredDuringSchedulingIgnoredDuringExecution" (dict "nodeSelectorTerms" (list (dict "matchExpressions" $all))) -}}
{{- $_ := set $local "nodeAffinity" $na -}}
{{- end -}}
{{- end -}}
{{- if $local }}{{ toYaml $local }}{{ end -}}
{{- end -}}
