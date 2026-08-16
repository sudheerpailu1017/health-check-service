{{- define "health-check-service.name" -}}
{{- default .Chart.Name .Values.nameOverride | trunc 63 | trimSuffix "-" -}}
{{- end -}}

{{- define "health-check-service.fullname" -}}
{{- if .Values.fullnameOverride -}}
{{- .Values.fullnameOverride | trunc 63 | trimSuffix "-" -}}
{{- else -}}
{{- printf "%s" (include "health-check-service.name" .) | trunc 63 | trimSuffix "-" -}}
{{- end -}}
{{- end -}}

{{- define "health-check-service.labels" -}}
app.kubernetes.io/name: {{ include "health-check-service.name" . }}
helm.sh/chart: {{ printf "%s-%s" .Chart.Name .Chart.Version | replace "+" "_" }}
app.kubernetes.io/instance: {{ .Release.Name }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
{{- end -}}

{{- define "health-check-service.selectorLabels" -}}
app.kubernetes.io/name: {{ include "health-check-service.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
{{- end -}}

{{- define "health-check-service.retentionName" -}}
{{- printf "%s-retention" (include "health-check-service.fullname" .) | trunc 52 | trimSuffix "-" -}}
{{- end -}}

{{- define "health-check-service.databaseSecretName" -}}
{{- if .Values.postgresql.enabled -}}
{{- printf "%s-postgresql" .Release.Name | trunc 63 | trimSuffix "-" -}}
{{- else -}}
{{- required "database.existingSecret is required when postgresql.enabled=false" .Values.database.existingSecret -}}
{{- end -}}
{{- end -}}

{{- define "health-check-service.databaseSecretKey" -}}
{{- if .Values.postgresql.enabled -}}
{{- .Values.postgresql.auth.secretKeys.databaseURL -}}
{{- else -}}
{{- .Values.database.secretKeys.url -}}
{{- end -}}
{{- end -}}

{{- define "health-check-service.authSecretName" -}}
{{- required "auth.existingSecret is required when application.enabled=true" .Values.auth.existingSecret -}}
{{- end -}}

{{- define "health-check-service.validate" -}}
{{- if and (not .Values.postgresql.enabled) (eq (trim .Values.database.existingSecret) "") -}}
{{- fail "database.existingSecret is required when postgresql.enabled=false" -}}
{{- end -}}
{{- if and .Values.application.enabled (eq (trim .Values.auth.existingSecret) "") -}}
{{- fail "auth.existingSecret is required when application.enabled=true" -}}
{{- end -}}
{{- if .Values.retention.enabled -}}
{{- if lt (int .Values.retention.historyDays) 1 -}}
{{- fail "retention.historyDays and retention.disabledHistoryDays must be >= 1 when retention.enabled=true" -}}
{{- end -}}
{{- if lt (int .Values.retention.disabledHistoryDays) 1 -}}
{{- fail "retention.historyDays and retention.disabledHistoryDays must be >= 1 when retention.enabled=true" -}}
{{- end -}}
{{- if lt (int .Values.retention.batchSize) 1 -}}
{{- fail "retention.batchSize must be >= 1 when retention.enabled=true" -}}
{{- end -}}
{{- if eq (trim .Values.retention.schedule) "" -}}
{{- fail "retention.schedule is required when retention.enabled=true" -}}
{{- end -}}
{{- end -}}
{{- end -}}
