{{/* Chart name, overridable. */}}
{{- define "cello.name" -}}
{{- default .Chart.Name .Values.nameOverride | trunc 63 | trimSuffix "-" -}}
{{- end -}}

{{/* Fully qualified name: the release name, with the chart name added unless it is part of it. */}}
{{- define "cello.fullname" -}}
{{- if .Values.fullnameOverride -}}
{{- .Values.fullnameOverride | trunc 63 | trimSuffix "-" -}}
{{- else -}}
{{- $name := default .Chart.Name .Values.nameOverride -}}
{{- if contains $name .Release.Name -}}
{{- .Release.Name | trunc 63 | trimSuffix "-" -}}
{{- else -}}
{{- printf "%s-%s" .Release.Name $name | trunc 63 | trimSuffix "-" -}}
{{- end -}}
{{- end -}}
{{- end -}}

{{/* Labels the Deployment selects pods by; immutable after install. */}}
{{- define "cello.selectorLabels" -}}
app.kubernetes.io/name: {{ include "cello.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
{{- end -}}

{{/* Labels on every object. */}}
{{- define "cello.labels" -}}
helm.sh/chart: {{ printf "%s-%s" .Chart.Name .Chart.Version | replace "+" "_" | trunc 63 | trimSuffix "-" }}
{{ include "cello.selectorLabels" . }}
app.kubernetes.io/version: {{ .Values.image.tag | default .Chart.AppVersion | quote }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
app.kubernetes.io/component: orchestrator
app.kubernetes.io/part-of: cello
{{- end -}}

{{/* Cluster-scoped objects need a name that cannot collide across namespaces. */}}
{{- define "cello.clusterRoleName" -}}
{{- printf "%s-%s" .Release.Namespace (include "cello.fullname" .) | trunc 63 | trimSuffix "-" -}}
{{- end -}}

{{/* The rules of one document of files/role.yaml, which make generate writes: a ClusterRole and a Role. Call with dict "root" . "kind" "<Kind>". */}}
{{- define "cello.generatedRules" -}}
{{- $kind := .kind -}}
{{- range regexSplit "(?m)^---\\s*$" (.root.Files.Get "files/role.yaml") -1 -}}
{{- $doc := fromYaml . -}}
{{- if eq (get $doc "kind") $kind -}}
{{- toYaml (get $doc "rules") -}}
{{- end -}}
{{- end -}}
{{- end -}}

{{/* Volume of the CA certificate Secret for a private Postgres CA (database.caSecret). */}}
{{- define "cello.databaseCA.volumes" -}}
- name: database-ca
  secret:
    secretName: {{ .Values.database.caSecret.name }}
    items:
      - key: {{ .Values.database.caSecret.key }}
        path: ca.crt
{{- end -}}

{{/* Mount of that volume; the DATABASE_URL names it with sslrootcert=/etc/cello/database-ca/ca.crt. */}}
{{- define "cello.databaseCA.volumeMounts" -}}
- name: database-ca
  mountPath: /etc/cello/database-ca
  readOnly: true
{{- end -}}

{{/* Orchestrator image reference. */}}
{{- define "cello.image" -}}
{{- if .Values.image.digest -}}
{{- printf "%s@%s" .Values.image.repository .Values.image.digest -}}
{{- else -}}
{{- printf "%s:%s" .Values.image.repository (default .Chart.AppVersion .Values.image.tag) -}}
{{- end -}}
{{- end -}}

{{/* Labels of the migration Job's pod. The name differs from cello.selectorLabels: the Service must never route to a pod that has no listener. */}}
{{- define "cello.migrationLabels" -}}
helm.sh/chart: {{ printf "%s-%s" .Chart.Name .Chart.Version | replace "+" "_" | trunc 63 | trimSuffix "-" }}
app.kubernetes.io/name: {{ printf "%s-migrate" (include "cello.name" . | trunc 56 | trimSuffix "-") }}
app.kubernetes.io/instance: {{ .Release.Name }}
app.kubernetes.io/version: {{ .Values.image.tag | default .Chart.AppVersion | quote }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
app.kubernetes.io/component: migrations
app.kubernetes.io/part-of: cello
{{- end -}}
