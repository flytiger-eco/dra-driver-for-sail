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
