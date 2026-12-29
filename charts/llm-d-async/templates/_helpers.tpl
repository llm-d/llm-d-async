{{/*
Expand the name of the chart.
*/}}
{{- define "llm-d-async.name" -}}
{{- default .Chart.Name .Values.nameOverride | trunc 63 | trimSuffix "-" }}
{{- end }}

{{/*
Create a default fully qualified app name.
We truncate at 63 chars because some Kubernetes name fields are limited to this (by the DNS naming spec).
If release name contains chart name it will be used as a full name.
*/}}
{{- define "llm-d-async.fullname" -}}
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
Create chart name and version as used by the chart label.
*/}}
{{- define "llm-d-async.chart" -}}
{{- printf "%s-%s" .Chart.Name .Chart.Version | replace "+" "_" | trunc 63 | trimSuffix "-" }}
{{- end }}

{{/*
Common labels
*/}}
{{- define "llm-d-async.labels" -}}
helm.sh/chart: {{ include "llm-d-async.chart" . }}
{{ include "llm-d-async.selectorLabels" . }}
{{- if .Chart.AppVersion }}
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
{{- end }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
{{- end }}

{{/*
Selector labels
*/}}
{{- define "llm-d-async.selectorLabels" -}}
app.kubernetes.io/name: {{ include "llm-d-async.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
{{- end }}

{{/*
Create the name of the service account to use
*/}}
{{- define "llm-d-async.serviceAccountName" -}}
{{- default (include "llm-d-async.fullname" .) .Values.serviceAccount.name }}
{{- end }}

{{/*
Effective transport type. Prefers the new ap.transport; otherwise derives it from
the deprecated ap.redis.enabled / ap.gcpPubSub.enabled / ap.messageQueueImpl values.
Renders empty when no backend is selected.
*/}}
{{- define "llm-d-async.transport" -}}
{{- if .Values.ap.transport -}}
{{- .Values.ap.transport -}}
{{- else if .Values.ap.redis.enabled -}}
{{- if eq (.Values.ap.messageQueueImpl | default "redis-pubsub") "redis-sortedset" -}}
redis-sortedset
{{- else -}}
redis-pubsub
{{- end -}}
{{- else if .Values.ap.gcpPubSub.enabled -}}
gcp-pubsub
{{- end -}}
{{- end }}

{{/*
Transport config JSON document passed via --transport-config. On the new surface
it is ap.transportConfig verbatim; otherwise it is synthesized from the deprecated
per-backend values so existing values files keep working.
*/}}
{{- define "llm-d-async.transportConfig" -}}
{{- if .Values.ap.transport -}}
{{- /* urlSecret is a chart-only directive (it mounts the Secret and passes its URL through --transport-url-file);
       strip it so it is never passed to the processor or rendered into args. */ -}}
{{- omit .Values.ap.transportConfig "urlSecret" | toJson -}}
{{- else -}}
{{- include "llm-d-async.legacyTransportConfig" . -}}
{{- end -}}
{{- end }}

{{/*
Normalized inline transport URL. Empty and whitespace-only values are unset.
*/}}
{{- define "llm-d-async.inlineTransportURL" -}}
{{- if .Values.ap.transport -}}
{{- trim (toString (default "" (dig "url" "" (.Values.ap.transportConfig | default dict)))) -}}
{{- end -}}
{{- end }}

{{/*
Normalized URL value for a chart-created transport Secret.
*/}}
{{- define "llm-d-async.urlSecretURL" -}}
{{- if .Values.ap.transport -}}
{{- trim (toString (default "" (dig "urlSecret" "url" "" (.Values.ap.transportConfig | default dict)))) -}}
{{- end -}}
{{- end }}

{{/*
User-provided name of an existing transport URL Secret.
*/}}
{{- define "llm-d-async.urlSecretRefName" -}}
{{- if .Values.ap.transport -}}
{{- trim (toString (default "" (dig "urlSecret" "name" "" (.Values.ap.transportConfig | default dict)))) -}}
{{- end -}}
{{- end }}

{{/*
Normalized deprecated Redis URL.
*/}}
{{- define "llm-d-async.legacyRedisURL" -}}
{{- trim (toString (default "" .Values.ap.redis.url)) -}}
{{- end }}

{{/*
Synthesize a transport config JSON document from the deprecated per-backend chart
values (ap.redis.* / ap.gcpPubSub.* / ap.otel.redisTracing). The Redis "url" is
deliberately left unset so the mounted urlSecret supplies it.
*/}}
{{- define "llm-d-async.legacyTransportConfig" -}}
{{- $ap := .Values.ap -}}
{{- $transport := include "llm-d-async.transport" . -}}
{{- $cfg := dict -}}
{{- if eq $transport "redis-pubsub" -}}
{{- if and $ap.otel.redisTracing $ap.otel.endpoint -}}{{- $_ := set $cfg "enable_tracing" true -}}{{- end -}}
{{- if $ap.redis.queuesConfig -}}
{{- $_ := set $cfg "queues" $ap.redis.queuesConfig -}}
{{- else -}}
{{- $_ := set $cfg "queues" (list (dict "queue_name" "request-queue" "igw_base_url" $ap.igwBaseURL "request_path_url" $ap.redis.requestPathURL)) -}}
{{- end -}}
{{- else if eq $transport "redis-sortedset" -}}
{{- $_ := set $cfg "result_queue_name" ($ap.redis.resultQueueName | default "result-list") -}}
{{- $_ := set $cfg "poll_interval_ms" (int ($ap.redis.pollIntervalMs | default 1000)) -}}
{{- $_ := set $cfg "batch_size" (int ($ap.redis.batchSize | default 10)) -}}
{{- if and $ap.otel.redisTracing $ap.otel.endpoint -}}{{- $_ := set $cfg "enable_tracing" true -}}{{- end -}}
{{- if $ap.redis.queuesConfig -}}
{{- $_ := set $cfg "queues" $ap.redis.queuesConfig -}}
{{- else -}}
{{- $q := dict "queue_name" ($ap.redis.requestQueueName | default "request-sortedset") "igw_base_url" $ap.igwBaseURL "request_path_url" $ap.redis.requestPathURL -}}
{{- if $ap.redis.gateType -}}
{{- $_ := set $q "gate_type" $ap.redis.gateType -}}
{{- $gp := dict -}}
{{- range $k, $v := $ap.redis.gateParams -}}{{- $_ := set $gp $k ($v | toString) -}}{{- end -}}
{{- $_ := set $q "gate_params" $gp -}}
{{- end -}}
{{- $_ := set $cfg "queues" (list $q) -}}
{{- end -}}
{{- else if eq $transport "gcp-pubsub" -}}
{{- $_ := set $cfg "project_id" $ap.gcpPubSub.projectId -}}
{{- $_ := set $cfg "result_topic_id" $ap.gcpPubSub.resultTopicId -}}
{{- if $ap.gcpPubSub.topicsConfig -}}
{{- $_ := set $cfg "topics" $ap.gcpPubSub.topicsConfig -}}
{{- else -}}
{{- $_ := set $cfg "topics" (list (dict "subscriber_id" $ap.gcpPubSub.requestSubscriberId "igw_base_url" $ap.igwBaseURL "request_path_url" $ap.gcpPubSub.requestPathURL)) -}}
{{- end -}}
{{- end -}}
{{- $cfg | toJson -}}
{{- end }}

{{/*
Report whether any deprecated per-backend transport value is in use. Drives the
migration warning in NOTES.txt.
*/}}
{{- define "llm-d-async.usingDeprecatedTransport" -}}
{{- if and (not .Values.ap.transport) (or .Values.ap.redis.enabled .Values.ap.gcpPubSub.enabled) -}}
true
{{- end -}}
{{- end }}

{{/*
Report whether the deprecated ap.redis.* connection inputs are in use. On the new
surface the Redis connection belongs in ap.transportConfig.urlSecret; ap.redis.url
and ap.redis.secretName are retained for backwards compatibility only. Only warn
when the effective transport is Redis and the connection actually comes from
ap.redis.* (i.e. the new urlSecret surface is not configured), so the migration
notice never fires for a non-Redis backend or when urlSecret already supersedes it.
*/}}
{{- define "llm-d-async.usingDeprecatedRedisConn" -}}
{{- $transport := include "llm-d-async.transport" . -}}
{{- $hasURLSecret := or (include "llm-d-async.urlSecretURL" .) (include "llm-d-async.urlSecretRefName" .) -}}
{{- $legacyRedisURL := include "llm-d-async.legacyRedisURL" . -}}
{{- if and (hasPrefix "redis" $transport) (not $hasURLSecret) (or $legacyRedisURL .Values.ap.redis.secretName) -}}
true
{{- end -}}
{{- end }}

{{/*
Name of the connection Secret the chart creates from a literal URL.
*/}}
{{- define "llm-d-async.createdSecretName" -}}
{{- if eq (include "llm-d-async.transport" .) "sql" -}}
{{- printf "%s-sql" (include "llm-d-async.fullname" .) -}}
{{- else -}}
{{- printf "%s-redis" (include "llm-d-async.fullname" .) -}}
{{- end -}}
{{- end }}

{{/*
Resolve the URL Secret name for the Redis or SQL transports. If redis.url is
set, the chart creates a Secret named <fullname>-redis; otherwise it uses the
user-provided Secret name.
*/}}
{{- define "llm-d-async.urlSecretName" -}}
{{- $transport := include "llm-d-async.transport" . -}}
{{- $usesURL := or (hasPrefix "redis" $transport) (eq $transport "sql") -}}
{{- $urlSecretURL := include "llm-d-async.urlSecretURL" . -}}
{{- $urlSecretRefName := include "llm-d-async.urlSecretRefName" . -}}
{{- $legacyRedisURL := include "llm-d-async.legacyRedisURL" . -}}
{{- if and $usesURL .Values.ap.transport $urlSecretURL -}}
{{- include "llm-d-async.createdSecretName" . -}}
{{- else if and $usesURL .Values.ap.transport $urlSecretRefName -}}
{{- $urlSecretRefName -}}
{{- else if and (hasPrefix "redis" $transport) $legacyRedisURL -}}
{{- printf "%s-redis" (include "llm-d-async.fullname" .) -}}
{{- else if hasPrefix "redis" $transport -}}
{{- .Values.ap.redis.secretName -}}
{{- end -}}
{{- end }}

{{/*
Resolve the URL Secret key. When the chart creates the Secret, the key is
always "url".
*/}}
{{- define "llm-d-async.urlSecretKey" -}}
{{- $transport := include "llm-d-async.transport" . -}}
{{- $usesURL := or (hasPrefix "redis" $transport) (eq $transport "sql") -}}
{{- $urlSecretURL := include "llm-d-async.urlSecretURL" . -}}
{{- $urlSecretRefName := include "llm-d-async.urlSecretRefName" . -}}
{{- $legacyRedisURL := include "llm-d-async.legacyRedisURL" . -}}
{{- if and $usesURL .Values.ap.transport $urlSecretURL -}}
url
{{- else if and $usesURL .Values.ap.transport $urlSecretRefName -}}
{{- dig "urlSecret" "key" "url" (.Values.ap.transportConfig | default dict) | default "url" -}}
{{- else if and (hasPrefix "redis" $transport) $legacyRedisURL -}}
url
{{- else if hasPrefix "redis" $transport -}}
{{- .Values.ap.redis.secretKey -}}
{{- end -}}
{{- end }}
