{{/*
Alert rules. Names, expressions, thresholds and texts are catalogued in docs/alerts/catalog.md.
*/}}

{{/* Selector of the orchestrator's pods. */}}
{{- define "cello.alerts.pods" -}}
pod=~"{{ include "cello.fullname" . }}-[a-z0-9]+-[a-z0-9]+"
{{- end -}}

{{/* Selector of series that Prometheus labels with the scrape target's namespace. */}}
{{- define "cello.alerts.target" -}}
namespace="{{ .Release.Namespace }}",{{ include "cello.alerts.pods" . }}
{{- end -}}

{{/*
One entry per alert, in catalog order: name, group, scope (release, pipeline or task), for,
threshold (true when the alert has one), summary and description.
*/}}
{{- define "cello.alerts.registry" -}}
- name: CelloOrchestratorUnavailable
  group: availability
  scope: release
  for: 5m
  threshold: false
  summary: 'Orchestrator `{{`{{ $labels.deployment }}`}}` has no available replica'
  description: 'No replica has been available for 5 minutes: no run starts or advances and workers cannot poll.'
- name: CelloOrchestratorNotReady
  group: availability
  scope: release
  for: 5m
  threshold: false
  summary: 'Orchestrator pod `{{`{{ $labels.pod }}`}}` is not ready'
  description: 'The pod has failed its readiness check for 5 minutes; /readyz names the failing check (database, task_listener or schema).'
- name: CelloMetricsTargetDown
  group: availability
  scope: release
  for: 10m
  threshold: false
  summary: 'Prometheus cannot scrape the orchestrator'
  description: 'The metrics target has been down or absent for 10 minutes; every other cello alert is blind until it returns.'
- name: CelloEngineTickStalled
  group: engine
  scope: release
  for: 5m
  threshold: true
  summary: 'The run engine has stopped ticking'
  description: 'The engine last finished a pass {{`{{ $value | humanizeDuration }}`}} ago; no run starts or advances.'
- name: CelloNoLeader
  group: engine
  scope: release
  for: 2m
  threshold: false
  summary: 'No orchestrator replica holds the leader lease'
  description: 'For 2 minutes no replica has led: no run starts or advances, no worker expires and no Pipeline is reconciled.'
- name: CelloEngineErrors
  group: engine
  scope: release
  for: 10m
  threshold: true
  summary: 'The run engine keeps logging errors'
  description: 'The engine logged {{`{{ $value | printf "%.0f" }}`}} errors in the last 5 minutes and has done so for 10 minutes.'
- name: CelloQueueStatsStale
  group: engine
  scope: release
  for: 5m
  threshold: true
  summary: 'The `{{`{{ $labels.collector }}`}}` gauges are stale'
  description: 'The collector last refreshed its gauges {{`{{ $value | humanizeDuration }}`}} ago; alerts that read them see old values.'
- name: CelloHttp5xxRate
  group: engine
  scope: release
  for: 5m
  threshold: true
  summary: 'The orchestrator API is returning 5xx responses'
  description: '{{`{{ $value | humanizePercentage }}`}} of API requests returned 5xx over 10 minutes.'
- name: CelloScheduleOverdue
  group: schedules
  scope: pipeline
  for: 5m
  threshold: true
  summary: 'Pipeline {{`{{ $labels.namespace }}`}}/{{`{{ $labels.pipeline }}`}} missed its schedule'
  description: 'Its next run was due {{`{{ $value | humanizeDuration }}`}} ago.'
- name: CelloNoRecentSuccess
  group: schedules
  scope: pipeline
  for: 5m
  threshold: true
  summary: 'Pipeline {{`{{ $labels.namespace }}`}}/{{`{{ $labels.pipeline }}`}} has no recent successful run'
  description: 'Its last successful run finished {{`{{ $value | humanizeDuration }}`}} ago.'
- name: CelloRunFailureRate
  group: runs
  scope: pipeline
  for: 5m
  threshold: true
  summary: 'Runs of pipeline {{`{{ $labels.namespace }}`}}/{{`{{ $labels.pipeline }}`}} are failing'
  description: '{{`{{ $value | humanizePercentage }}`}} of its runs that finished in the last hour failed.'
- name: CelloRunStuck
  group: runs
  scope: pipeline
  for: 5m
  threshold: true
  summary: 'A run of pipeline {{`{{ $labels.namespace }}`}}/{{`{{ $labels.pipeline }}`}} is stuck'
  description: 'Its oldest running run started {{`{{ $value | humanizeDuration }}`}} ago.'
- name: CelloPipelineNotAccepted
  group: runs
  scope: pipeline
  for: 10m
  threshold: false
  summary: 'Pipeline {{`{{ $labels.namespace }}`}}/{{`{{ $labels.pipeline }}`}} is not accepted'
  description: 'The orchestrator has rejected the spec for 10 minutes; the pipeline does not run until the spec is fixed. The Accepted condition carries the reason.'
- name: CelloQueueBacklog
  group: queues
  scope: task
  for: 30m
  threshold: true
  summary: '`{{`{{ $value }}`}}` tasks are queued for {{`{{ $labels.task_name }}`}}'
  description: 'The queue of {{`{{ $labels.task_name }}`}} has been above its backlog threshold for 30 minutes; its workers are not keeping up.'
- name: CelloQueueOldestAge
  group: queues
  scope: task
  for: 10m
  threshold: true
  summary: 'The oldest {{`{{ $labels.task_name }}`}} task has waited {{`{{ $value | humanizeDuration }}`}}'
  description: 'The oldest claimable task of {{`{{ $labels.task_name }}`}} has waited {{`{{ $value | humanizeDuration }}`}}; workers are missing, full or paused.'
- name: CelloTaskRetryRate
  group: queues
  scope: task
  for: 5m
  threshold: true
  summary: 'Deliveries of {{`{{ $labels.task_name }}`}} keep failing'
  description: '{{`{{ $value | humanizePercentage }}`}} of the deliveries of {{`{{ $labels.task_name }}`}} in the last hour failed, timed out or lost their worker.'
- name: CelloTaskFailures
  group: queues
  scope: task
  for: 5m
  threshold: true
  summary: 'Tasks of {{`{{ $labels.task_name }}`}} are failing'
  description: '{{`{{ $value | printf "%.0f" }}`}} tasks of {{`{{ $labels.task_name }}`}} ended failed in the last hour.'
- name: CelloQueuedWithoutWorkers
  group: workers
  scope: task
  for: 5m
  threshold: false
  summary: '{{`{{ $labels.task_name }}`}} has queued tasks and no worker'
  description: '`{{`{{ $value }}`}}` tasks of {{`{{ $labels.task_name }}`}} are queued and no worker is registered for it.'
- name: CelloWorkerExpirations
  group: workers
  scope: task
  for: 5m
  threshold: true
  summary: 'Workers of {{`{{ $labels.task_name }}`}} keep expiring'
  description: '{{`{{ $value | printf "%.0f" }}`}} workers of {{`{{ $labels.task_name }}`}} went silent and were removed in the last 10 minutes.'
- name: CelloWorkerDeploymentUnavailable
  group: workers
  scope: pipeline
  for: 10m
  threshold: false
  summary: 'Managed workers of {{`{{ $labels.namespace }}`}}/{{`{{ $labels.pipeline }}`}} stage {{`{{ $labels.task_name }}`}} are unavailable'
  description: 'The stage wants worker pods and none has been available for 10 minutes; its tasks wait for a worker.'
- name: CelloWorkerAutoscalerAtMax
  group: workers
  scope: pipeline
  for: 15m
  threshold: false
  summary: 'Stage {{`{{ $labels.task_name }}`}} of {{`{{ $labels.namespace }}`}}/{{`{{ $labels.pipeline }}`}} is pinned at its maximum replicas with a backlog'
  description: 'The autoscaler has held the stage at worker.replicas.max for 15 minutes while tasks are queued; raise the maximum or the capacity.'
- name: CelloDatabasePoolSaturated
  group: database
  scope: release
  for: 10m
  threshold: true
  summary: 'The database pool of `{{`{{ $labels.pod }}`}}` is nearly exhausted'
  description: '{{`{{ $value | humanizePercentage }}`}} of the pool has been in use for 10 minutes; requests wait for a connection.'
- name: CelloDatabaseListenReconnects
  group: database
  scope: release
  for: 5m
  threshold: true
  summary: 'The `{{`{{ $labels.channel }}`}}` LISTEN connection keeps dropping'
  description: 'The connection was lost {{`{{ $value | printf "%.0f" }}`}} times in 15 minutes; wake-ups fall back to polling.'
- name: CelloScheduleDelayFastBurn
  group: slo
  scope: release
  for: 2m
  threshold: true
  summary: 'Scheduled runs start late and the schedule delay budget burns fast'
  description: '{{`{{ $value | humanizePercentage }}`}} of the scheduled runs of the last hour started more than 60 s after their tick; the 30 day error budget of the schedule delay objective is consumed far faster than it is earned.'
- name: CelloScheduleDelaySlowBurn
  group: slo
  scope: release
  for: 15m
  threshold: true
  summary: 'Scheduled runs keep starting late and the schedule delay budget burns steadily'
  description: '{{`{{ $value | humanizePercentage }}`}} of the scheduled runs of the last 6 hours started more than 60 s after their tick; at this rate the 30 day error budget of the schedule delay objective runs out early.'
- name: CelloQueueWaitFastBurn
  group: slo
  scope: release
  for: 2m
  threshold: true
  summary: 'Tasks wait too long to be claimed and the queue wait budget burns fast'
  description: '{{`{{ $value | humanizePercentage }}`}} of the tasks claimed in the last hour waited more than 300 s; the 30 day error budget of the queue wait objective is consumed far faster than it is earned.'
- name: CelloQueueWaitSlowBurn
  group: slo
  scope: release
  for: 15m
  threshold: true
  summary: 'Tasks keep waiting too long to be claimed and the queue wait budget burns steadily'
  description: '{{`{{ $value | humanizePercentage }}`}} of the tasks claimed in the last 6 hours waited more than 300 s; at this rate the 30 day error budget of the queue wait objective runs out early.'
- name: CelloRunSuccessFastBurn
  group: slo
  scope: pipeline
  for: 2m
  threshold: true
  summary: 'Runs of pipeline {{`{{ $labels.namespace }}`}}/{{`{{ $labels.pipeline }}`}} fail and its success budget burns fast'
  description: '{{`{{ $value | humanizePercentage }}`}} of its finished runs of the last hour failed; the 30 day error budget of the run success objective is consumed far faster than it is earned.'
- name: CelloRunSuccessSlowBurn
  group: slo
  scope: pipeline
  for: 15m
  threshold: true
  summary: 'Runs of pipeline {{`{{ $labels.namespace }}`}}/{{`{{ $labels.pipeline }}`}} keep failing and its success budget burns steadily'
  description: '{{`{{ $value | humanizePercentage }}`}} of its finished runs of the last 6 hours failed; at this rate the 30 day error budget of the run success objective runs out early.'
{{- end -}}

{{/*
Expression templates, one per alert. Arguments: target, pods, namespace, deployment (the
fullname), release (namespace/fullname, the cello_release label of the recording rules), slo (the
objectives), threshold and sel (extra matchers, empty or starting with a comma).
*/}}
{{- define "cello.alerts.expr.CelloOrchestratorUnavailable" -}}
max by (namespace, deployment) (kube_deployment_status_replicas_available{namespace="{{ .namespace }}",deployment="{{ .deployment }}"}) < 1
{{- end -}}

{{- define "cello.alerts.expr.CelloOrchestratorNotReady" -}}
max by (namespace, pod) (kube_pod_status_ready{ {{- .target }},condition="true"}) == 0
{{- end -}}

{{- define "cello.alerts.expr.CelloMetricsTargetDown" -}}
max by (namespace, pod) (up{ {{- .target }}}) == 0 or absent(up{ {{- .target }}})
{{- end -}}

{{- define "cello.alerts.expr.CelloEngineTickStalled" -}}
min(timestamp(cello_engine_last_tick_timestamp_seconds{ {{- .target }}}) - cello_engine_last_tick_timestamp_seconds{ {{- .target }}}) > {{ .threshold }}
{{- end -}}

{{- define "cello.alerts.expr.CelloNoLeader" -}}
max(leader_election_master_status{ {{- .target }}}) < 1
{{- end -}}

{{- define "cello.alerts.expr.CelloEngineErrors" -}}
sum(increase(cello_engine_tick_errors_total{ {{- .target }}}[5m])) > {{ .threshold }}
{{- end -}}

{{- define "cello.alerts.expr.CelloQueueStatsStale" -}}
time() - max by (collector) (cello_collector_last_success_timestamp_seconds{ {{- .target }}}) > {{ .threshold }}
{{- end -}}

{{- define "cello.alerts.expr.CelloHttp5xxRate" -}}
(sum(rate(cello_http_requests_total{ {{- .target }},route!~"/healthz|/readyz",code=~"5.."}[10m])) / sum(rate(cello_http_requests_total{ {{- .target }},route!~"/healthz|/readyz"}[10m]))) > {{ .threshold }}
and
sum(rate(cello_http_requests_total{ {{- .target }},route!~"/healthz|/readyz"}[10m])) > 0.05
{{- end -}}

{{- define "cello.alerts.expr.CelloScheduleOverdue" -}}
time() - max by (namespace, pipeline) (cello_schedule_next_run_timestamp_seconds{ {{- .pods }}{{ .sel }}}) > {{ .threshold }}
{{- end -}}

{{- define "cello.alerts.expr.CelloNoRecentSuccess" -}}
(time() - max by (namespace, pipeline) (cello_pipeline_last_success_timestamp_seconds{ {{- .pods }}{{ .sel }}}) > {{ .threshold }})
and on (namespace, pipeline)
max by (namespace, pipeline) (cello_schedule_next_run_timestamp_seconds{ {{- .pods }}{{ .sel }}})
{{- end -}}

{{- define "cello.alerts.expr.CelloRunFailureRate" -}}
(sum by (namespace, pipeline) (increase(cello_runs_finished_total{ {{- .pods }},state="failed"{{ .sel }}}[1h])) / sum by (namespace, pipeline) (increase(cello_runs_finished_total{ {{- .pods }}{{ .sel }}}[1h]))) > {{ .threshold }}
and
sum by (namespace, pipeline) (increase(cello_runs_finished_total{ {{- .pods }}{{ .sel }}}[1h])) >= 3
{{- end -}}

{{- define "cello.alerts.expr.CelloRunStuck" -}}
time() - min by (namespace, pipeline) (cello_runs_oldest_running_start_timestamp_seconds{ {{- .pods }}{{ .sel }}}) > {{ .threshold }}
{{- end -}}

{{- define "cello.alerts.expr.CelloPipelineNotAccepted" -}}
max by (namespace, pipeline) (cello_pipeline_accepted{ {{- .pods }}{{ .sel }}}) == 0
{{- end -}}

{{- define "cello.alerts.expr.CelloQueueBacklog" -}}
max by (task_name) (cello_tasks{ {{- .target }},state="queued"{{ .sel }}}) > {{ .threshold }}
{{- end -}}

{{- define "cello.alerts.expr.CelloQueueOldestAge" -}}
max by (task_name) (cello_queue_oldest_queued_age_seconds{ {{- .target }}{{ .sel }}}) > {{ .threshold }}
{{- end -}}

{{- define "cello.alerts.expr.CelloTaskRetryRate" -}}
(sum by (task_name) (increase(cello_task_attempts_total{ {{- .target }},reason!="succeeded"{{ .sel }}}[1h])) / sum by (task_name) (increase(cello_task_attempts_total{ {{- .target }}{{ .sel }}}[1h]))) > {{ .threshold }}
and
sum by (task_name) (increase(cello_task_attempts_total{ {{- .target }},reason!="succeeded"{{ .sel }}}[1h])) >= 3
{{- end -}}

{{- define "cello.alerts.expr.CelloTaskFailures" -}}
sum by (task_name) (increase(cello_tasks_completed_total{ {{- .target }},status="failed"{{ .sel }}}[1h])) >= {{ .threshold }}
{{- end -}}

{{- define "cello.alerts.expr.CelloQueuedWithoutWorkers" -}}
max by (task_name) (cello_tasks{ {{- .target }},state="queued"{{ .sel }}}) > 0
unless on (task_name)
max by (task_name) (cello_workers_registered{ {{- .target }}{{ .sel }}}) > 0
{{- end -}}

{{- define "cello.alerts.expr.CelloWorkerExpirations" -}}
sum by (task_name) (increase(cello_worker_expirations_total{ {{- .target }}{{ .sel }}}[10m])) > {{ .threshold }}
{{- end -}}

{{- define "cello.alerts.expr.CelloWorkerDeploymentUnavailable" -}}
max by (namespace, pipeline, task_name) (cello_worker_replicas_desired{ {{- .pods }}{{ .sel }}}) > 0
unless on (namespace, pipeline, task_name)
max by (namespace, pipeline, task_name) (cello_worker_replicas_available{ {{- .pods }}{{ .sel }}}) > 0
{{- end -}}

{{- define "cello.alerts.expr.CelloWorkerAutoscalerAtMax" -}}
max by (namespace, pipeline, task_name) (cello_worker_replicas_desired{ {{- .pods }}{{ .sel }}}) >= on (namespace, pipeline, task_name) max by (namespace, pipeline, task_name) (cello_worker_replicas_max{ {{- .pods }}{{ .sel }}})
and on (namespace, pipeline, task_name)
max by (namespace, pipeline, task_name) (cello_worker_queued_tasks{ {{- .pods }}{{ .sel }}}) > 0
{{- end -}}

{{- define "cello.alerts.expr.CelloDatabasePoolSaturated" -}}
max by (pod) (cello_db_connections_in_use{ {{- .target }}} / cello_db_connections_max_open{ {{- .target }}}) > {{ .threshold }}
{{- end -}}

{{- define "cello.alerts.expr.CelloDatabaseListenReconnects" -}}
sum by (channel) (increase(cello_db_listen_reconnects_total{ {{- .target }}}[15m])) > {{ .threshold }}
{{- end -}}

{{/*
Fails the render when alerts.pipelines holds something the rules cannot honour. The schema checks
the shape; names and scopes are checked here so that the message names the entry.
*/}}
{{- define "cello.alerts.validate" -}}
{{- $alerts := .Values.alerts -}}
{{- $registry := dict -}}
{{- range $entry := include "cello.alerts.registry" . | fromYamlArray -}}
{{- $_ := set $registry $entry.name $entry -}}
{{- end -}}
{{- range $key := keys $alerts.pipelines | sortAlpha -}}
{{- $cfg := index $alerts.pipelines $key -}}
{{- if not (regexMatch "^[a-z0-9]([-a-z0-9]*[a-z0-9])?/[a-z0-9]([-a-z0-9.]*[a-z0-9])?$" $key) -}}
{{- fail (printf "alerts.pipelines: key %q must be <namespace>/<pipeline>" $key) -}}
{{- end -}}
{{- $named := concat (default (list) $cfg.disabled) (keys (default (dict) $cfg.thresholds) | sortAlpha) -}}
{{- range $name := $named -}}
{{- $entry := index $registry $name -}}
{{- if not $entry -}}
{{- fail (printf "alerts.pipelines[%q]: unknown alert %q" $key $name) -}}
{{- end -}}
{{- if eq $entry.scope "release" -}}
{{- fail (printf "alerts.pipelines[%q]: alert %q is not per pipeline" $key $name) -}}
{{- end -}}
{{- if and (eq $entry.scope "task") (not $cfg.taskNames) -}}
{{- fail (printf "alerts.pipelines[%q]: taskNames is required for alert %q" $key $name) -}}
{{- end -}}
{{- end -}}
{{- range $name := keys (default (dict) $cfg.thresholds) | sortAlpha -}}
{{- if not (index $registry $name).threshold -}}
{{- fail (printf "alerts.pipelines[%q]: alert %q has no threshold" $key $name) -}}
{{- end -}}
{{- end -}}
{{- end -}}
{{- end -}}

{{/*
The pipelines of alerts.pipelines that disable or retune the alert, sorted by key, as a YAML list of
{ns, name, taskNames, disabled, threshold}; threshold is absent when the entry only disables.
*/}}
{{- define "cello.alerts.excluded" -}}
{{- $alerts := .root.Values.alerts -}}
{{- $out := list -}}
{{- range $key := keys $alerts.pipelines | sortAlpha -}}
{{- $cfg := index $alerts.pipelines $key -}}
{{- $disabled := has $.alert (default (list) $cfg.disabled) -}}
{{- $threshold := index (default (dict) $cfg.thresholds) $.alert -}}
{{- if or $disabled (not (kindIs "invalid" $threshold)) -}}
{{- $parts := splitList "/" $key -}}
{{- $item := dict "ns" (index $parts 0) "name" (index $parts 1) "taskNames" (default (list) $cfg.taskNames) "disabled" $disabled -}}
{{- if not (kindIs "invalid" $threshold) -}}
{{- $_ := set $item "threshold" $threshold -}}
{{- end -}}
{{- $out = append $out $item -}}
{{- end -}}
{{- end -}}
{{- toYaml $out -}}
{{- end -}}


{{- define "cello.alerts.expr.CelloScheduleDelayFastBurn" -}}
cello:slo_schedule_delay:error_ratio_rate1h{cello_release="{{ .release }}"} > ({{ .threshold }} * (1 - {{ .slo.scheduleDelay }}))
and
cello:slo_schedule_delay:error_ratio_rate5m{cello_release="{{ .release }}"} > ({{ .threshold }} * (1 - {{ .slo.scheduleDelay }}))
{{- end -}}

{{- define "cello.alerts.expr.CelloScheduleDelaySlowBurn" -}}
cello:slo_schedule_delay:error_ratio_rate6h{cello_release="{{ .release }}"} > ({{ .threshold }} * (1 - {{ .slo.scheduleDelay }}))
and
cello:slo_schedule_delay:error_ratio_rate30m{cello_release="{{ .release }}"} > ({{ .threshold }} * (1 - {{ .slo.scheduleDelay }}))
{{- end -}}

{{- define "cello.alerts.expr.CelloQueueWaitFastBurn" -}}
cello:slo_queue_wait:error_ratio_rate1h{cello_release="{{ .release }}"} > ({{ .threshold }} * (1 - {{ .slo.queueWait }}))
and
cello:slo_queue_wait:error_ratio_rate5m{cello_release="{{ .release }}"} > ({{ .threshold }} * (1 - {{ .slo.queueWait }}))
{{- end -}}

{{- define "cello.alerts.expr.CelloQueueWaitSlowBurn" -}}
cello:slo_queue_wait:error_ratio_rate6h{cello_release="{{ .release }}"} > ({{ .threshold }} * (1 - {{ .slo.queueWait }}))
and
cello:slo_queue_wait:error_ratio_rate30m{cello_release="{{ .release }}"} > ({{ .threshold }} * (1 - {{ .slo.queueWait }}))
{{- end -}}

{{- define "cello.alerts.expr.CelloRunSuccessFastBurn" -}}
cello:slo_run_success:error_ratio_rate1h{cello_release="{{ .release }}"{{ .sel }}} > ({{ .threshold }} * (1 - {{ .slo.runSuccess }}))
and on (namespace, pipeline)
cello:slo_run_success:error_ratio_rate5m{cello_release="{{ .release }}"{{ .sel }}} > ({{ .threshold }} * (1 - {{ .slo.runSuccess }}))
{{- end -}}

{{- define "cello.alerts.expr.CelloRunSuccessSlowBurn" -}}
cello:slo_run_success:error_ratio_rate6h{cello_release="{{ .release }}"{{ .sel }}} > ({{ .threshold }} * (1 - {{ .slo.runSuccess }}))
and on (namespace, pipeline)
cello:slo_run_success:error_ratio_rate30m{cello_release="{{ .release }}"{{ .sel }}} > ({{ .threshold }} * (1 - {{ .slo.runSuccess }}))
{{- end -}}

{{/*
The recording rules of the objectives: for each window the error ratio (the share of bad events of the objective's SLI,
see docs/slo.md) and the remaining 30 day error budget. They carry cello_release, so that the burn rate alerts of one
release never read the series of another.
*/}}
{{- define "cello.alerts.sloRecords" -}}
{{- $release := printf "%s/%s" .Release.Namespace (include "cello.fullname" .) -}}
{{- $pods := include "cello.alerts.pods" . -}}
{{- $target := include "cello.alerts.target" . -}}
{{- $targets := .Values.alerts.slo.targets -}}
{{- $labels := dict "cello_release" $release -}}
{{- $rules := list -}}
{{- range $w := list "5m" "30m" "1h" "6h" "30d" -}}
{{- $rules = append $rules (dict "record" (printf "cello:slo_schedule_delay:error_ratio_rate%s" $w) "labels" $labels
      "expr" (printf "1 - (sum(rate(cello_schedule_delay_seconds_bucket{%s,le=\"60\"}[%s])) / sum(rate(cello_schedule_delay_seconds_count{%s}[%s])))" $pods $w $pods $w)) -}}
{{- $rules = append $rules (dict "record" (printf "cello:slo_queue_wait:error_ratio_rate%s" $w) "labels" $labels
      "expr" (printf "1 - (sum(rate(cello_task_queue_wait_seconds_bucket{%s,le=\"300\"}[%s])) / sum(rate(cello_task_queue_wait_seconds_count{%s}[%s])))" $target $w $target $w)) -}}
{{- $rules = append $rules (dict "record" (printf "cello:slo_run_success:error_ratio_rate%s" $w) "labels" $labels
      "expr" (printf "sum by (namespace, pipeline) (rate(cello_runs_finished_total{%s,state=\"failed\"}[%s])) / sum by (namespace, pipeline) (rate(cello_runs_finished_total{%s,state=~\"succeeded|failed\"}[%s]))" $pods $w $pods $w)) -}}
{{- end -}}
{{- range $slo := list (list "schedule_delay" "scheduleDelay") (list "queue_wait" "queueWait") (list "run_success" "runSuccess") -}}
{{- $name := index $slo 0 -}}
{{- $rules = append $rules (dict "record" (printf "cello:slo_%s:error_budget_remaining" $name) "labels" $labels
      "expr" (printf "1 - cello:slo_%s:error_ratio_rate30d{cello_release=\"%s\"} / (1 - %v)" $name $release (index $targets (index $slo 1)))) -}}
{{- end -}}
{{- toYaml (dict "name" "cello.slo.records" "rules" $rules) -}}
{{- end -}}

{{/* The rule groups of the PrometheusRule, as a YAML list. */}}
{{- define "cello.alerts.groups" -}}
{{- $root := . -}}
{{- $alerts := .Values.alerts -}}
{{- $entries := include "cello.alerts.registry" . | fromYamlArray -}}
{{- $promNamespace := "{{ $labels.namespace }}" -}}
{{- $groups := list -}}
{{- if $alerts.groups.slo.enabled -}}
{{- $groups = append $groups (include "cello.alerts.sloRecords" $root | fromYaml) -}}
{{- end -}}
{{- range $group := list "availability" "engine" "schedules" "runs" "queues" "workers" "database" "slo" -}}
{{- if (index $alerts.groups $group).enabled -}}
{{- $rules := list -}}
{{- range $entry := $entries -}}
{{- if and (eq $entry.group $group) (not (has $entry.name $alerts.disabled)) -}}
{{- $threshold := "" -}}
{{- if $entry.threshold -}}
{{- $threshold = required (printf "alerts.thresholds.%s is required" $entry.name) (index $alerts.thresholds $entry.name) -}}
{{- end -}}
{{- $base := dict "target" (include "cello.alerts.target" $root) "pods" (include "cello.alerts.pods" $root) "namespace" $root.Release.Namespace "deployment" (include "cello.fullname" $root) "release" (printf "%s/%s" $root.Release.Namespace (include "cello.fullname" $root)) "slo" $alerts.slo.targets -}}
{{- $labels := dict "severity" (required (printf "alerts.severity.%s is required" $entry.name) (index $alerts.severity $entry.name)) "namespace" $root.Release.Namespace -}}
{{- if eq $entry.scope "pipeline" -}}
{{- $_ := set $labels "pipeline_namespace" $promNamespace -}}
{{- end -}}
{{- $annotations := dict "summary" $entry.summary "description" $entry.description "runbook_url" (printf "%s/%s.md" $alerts.runbookBaseUrl $entry.name) -}}
{{- $excluded := list -}}
{{- if ne $entry.scope "release" -}}
{{- $excluded = include "cello.alerts.excluded" (dict "root" $root "alert" $entry.name) | fromYamlArray -}}
{{- end -}}
{{- $sel := "" -}}
{{- if and $excluded (eq $entry.scope "task") -}}
{{- $names := list -}}
{{- range $item := $excluded -}}
{{- $names = concat $names $item.taskNames -}}
{{- end -}}
{{- $sel = printf ",task_name!~%q" (join "|" (uniq $names | sortAlpha)) -}}
{{- end -}}
{{- $expr := include (printf "cello.alerts.expr.%s" $entry.name) (merge (dict "threshold" $threshold "sel" $sel) $base) | trim -}}
{{- if and $excluded (eq $entry.scope "pipeline") -}}
{{- $vectors := list -}}
{{- range $item := $excluded -}}
{{- $vectors = append $vectors (printf "label_replace(label_replace(vector(1), \"namespace\", %q, \"\", \"\"), \"pipeline\", %q, \"\", \"\")" $item.ns $item.name) -}}
{{- end -}}
{{- $expr = printf "(%s)\nunless on (namespace, pipeline)\n(%s)" $expr (join " or " $vectors) -}}
{{- end -}}
{{- $rules = append $rules (dict "alert" $entry.name "expr" $expr "for" $entry.for "labels" $labels "annotations" $annotations) -}}
{{- range $item := $excluded -}}
{{- if and (not $item.disabled) (hasKey $item "threshold") -}}
{{- $itemSel := printf ",namespace=%q,pipeline=%q" $item.ns $item.name -}}
{{- if eq $entry.scope "task" -}}
{{- $itemSel = printf ",task_name=~%q" (join "|" (uniq $item.taskNames | sortAlpha)) -}}
{{- end -}}
{{- $itemLabels := deepCopy $labels -}}
{{- $_ := set $itemLabels "pipeline" $item.name -}}
{{- $_ := set $itemLabels "pipeline_namespace" $item.ns -}}
{{- $itemExpr := include (printf "cello.alerts.expr.%s" $entry.name) (merge (dict "threshold" $item.threshold "sel" $itemSel) $base) | trim -}}
{{- $rules = append $rules (dict "alert" $entry.name "expr" $itemExpr "for" $entry.for "labels" $itemLabels "annotations" $annotations) -}}
{{- end -}}
{{- end -}}
{{- end -}}
{{- end -}}
{{- if $rules -}}
{{- $groups = append $groups (dict "name" (printf "cello.%s" $group) "rules" $rules) -}}
{{- end -}}
{{- end -}}
{{- end -}}
{{- toYaml $groups -}}
{{- end -}}
