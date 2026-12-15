# Service level objectives

Three objectives say what "the orchestrator works" means. Each is a share of good events over 30 days, with an error budget (the share of bad events it allows), and burn rate alerts page when the budget is consumed faster than the objective can afford.

| Objective | Metric | SLI: good / total | Target | Window | Error budget |
| --- | --- | --- | --- | --- | --- |
| Schedule delay | `cello_schedule_delay_seconds` | scheduled runs started within 60 s of their schedule tick / scheduled runs started | 99% | 30 days | 1% (7 h 12 min of the 30 days): of every 1,000 scheduled runs 10 may start late |
| Queue wait | `cello_task_queue_wait_seconds` | tasks claimed within 300 s of being queued / tasks claimed | 95% | 30 days | 5% (36 h of the 30 days): of every 1,000 tasks 50 may wait longer |
| Run success | `cello_runs_finished_total` | runs that finished `succeeded` / runs that finished `succeeded` or `failed`, per pipeline | 99% | 30 days | 1% per pipeline (7 h 12 min of the 30 days): of every 1,000 runs of a pipeline 10 may fail |

The time equivalent of a budget is its share of the 30 days (1% of 30 days is 7 h 12 min): a total outage, in which every event is bad, uses the budget up in that time.

The targets are `alerts.slo.targets.scheduleDelay`, `queueWait` and `runSuccess` in the chart values. The 60 s and 300 s thresholds are histogram buckets of the metrics and are fixed.

## Why these targets

- **Schedule delay, 99% within 60 s.** A schedule has a one-minute resolution, so a run that starts within a minute of its tick is on time for every cron expression. The engine passes every second and starts due runs at once; the measured lateness at 100 pipelines per minute is a second or two (`docs/performance.md`). The 1% allows for engine restarts, leader failovers (about 17 s) and database restarts, each of which delays the runs that came due meanwhile.
- **Queue wait, 95% within 300 s.** Waiting for a worker is a capacity question, not a fault of the orchestrator: stages scale from zero (a pod start takes seconds to a minute), a burst may queue behind busy workers, and a stage's `maxParallel` or rate limit makes tasks wait by design. Five minutes is long enough that autoscaling and a burst have absorbed, short enough that a missing worker shows. The target is looser than the others because workers belong to the user.
- **Run success, 99% per pipeline.** A run fails when a task fails for good, which is mostly the user's code. The objective is per pipeline so that one broken pipeline pages for itself without being averaged away by healthy ones, and it counts `succeeded` and `failed` only: a cancelled run is neither good nor bad. Pipelines that fail more often by design can opt out or retune (`alerts.pipelines`).

## Burn rate alerts

The burn rate is the error ratio of a window divided by the budget, `(1 - target)`: 1 consumes exactly the budget over 30 days, 6 consumes it in 5 days. An alert needs a long window and a short one to exceed the same burn rate: the long window shows that the burn lasted, the short one that it still goes on, so the alert fires early and resolves soon after the cause is fixed.

| Alert | Burn rate | Windows (long / short) | For | Severity | Budget spent in a window | The whole budget lasts |
| --- | --- | --- | --- | --- | --- | --- |
| `Cello*FastBurn` | 6 | 1 h / 5 m | 2 m | critical | 0.83% per hour (5% in 6 h) | 5 days |
| `Cello*SlowBurn` | 2 | 6 h / 30 m | 15 m | warning | 0.28% per hour (1.7% in 6 h) | 15 days |

`*` is `ScheduleDelay`, `QueueWait` or `RunSuccess`. The fast burn pages: at that rate the budget is gone before the next working week. The slow burn is a ticket: it is a steady leak that nobody is paged for, which would still exhaust the budget within the 30 days. Both thresholds are tunable (`alerts.thresholds.Cello<Objective>FastBurn` and `SlowBurn`), and a burn rate below 1 would alert on a budget that is spent more slowly than it is earned, so keep them above 1.

## What the chart renders

The group `cello.slo.records` of the `PrometheusRule` holds the recording rules (the catalog lists them): `cello:slo_<objective>:error_ratio_rate<window>` for the windows `5m`, `30m`, `1h`, `6h` and `30d`, and `cello:slo_<objective>:error_budget_remaining`, which is `1 - error_ratio_rate30d / (1 - target)`: 1 for an untouched budget, 0 when it is spent, negative when it is overspent. Graph them in Grafana or query them for a review.

Prometheus must retain at least 30 days of data for the 30 day records to mean what they say: with a shorter retention `rate(...[30d])` covers only what is kept, and the remaining budget is computed over that.

The values: `alerts.groups.slo.enabled` (the records and the six alerts), `alerts.slo.targets.*` and, for each alert, `alerts.thresholds`, `alerts.severity` and `alerts.disabled`. See [`alerts/catalog.md`](alerts/catalog.md) and the runbooks `docs/runbooks/Cello{ScheduleDelay,QueueWait,RunSuccess}{Fast,Slow}Burn.md`.
