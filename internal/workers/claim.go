package workers

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/cellodotdev/cello/internal/platform/database"
)

// candidateColumns are what a claim reads of a queued task. A bare task has no namespace and pipeline; its queue
// scope is the empty strings.
const candidateColumns = `t.id, COALESCE(t.namespace, ''), COALESCE(t.pipeline, ''), t.priority, t.created_at, t.max_parallel,
	t.rate_limit_max, t.rate_limit_period_ms, t.updated_at, t.not_before`

// claimableSQL is the WHERE clause both candidate queries share: the queued tasks of task name $1 that are
// claimable at $2, in queues that are not paused at $2, of pipelines that are not suspended. A suspended
// pipeline's queued tasks are held until it resumes (ADR-0013); the pipelines (namespace, name) unique index serves
// the lookup, and a bare task never matches it.
const claimableSQL = `
t.state = 'queued' AND t.name = $1 AND (t.not_before IS NULL OR t.not_before <= $2)
AND NOT EXISTS (SELECT 1 FROM stage_queues q
    WHERE q.namespace = COALESCE(t.namespace, '') AND q.pipeline = COALESCE(t.pipeline, '') AND q.name = t.name AND q.paused_until > $2)
AND NOT EXISTS (SELECT 1 FROM pipelines p
    WHERE p.namespace = t.namespace AND p.name = t.pipeline AND COALESCE((p.spec->>'suspend')::boolean, false))`

// candidateSQL selects the highest priority, then oldest, claimable queued tasks of one task name, in every scope,
// for a worker that is not scoped. $3 is the limit. $4 is a JSON array of the "namespace/pipeline" queues to leave
// out: queues that are known to be at their limits and would crowd out the others.
// SKIP LOCKED makes concurrent claims take disjoint candidates without waiting for each other.
const candidateSQL = `
SELECT ` + candidateColumns + `
FROM tasks t
WHERE ` + claimableSQL + `
  AND (COALESCE(t.namespace, '') || '/' || COALESCE(t.pipeline, '')) <> ALL (SELECT jsonb_array_elements_text($4::jsonb))
ORDER BY t.priority DESC, t.created_at, t.id
LIMIT $3
FOR UPDATE OF t SKIP LOCKED`

// scopedCandidateSQL is candidateSQL for a worker scoped to namespace $4 and pipeline $5: only the tasks of that
// pipeline.
const scopedCandidateSQL = `
SELECT ` + candidateColumns + `
FROM tasks t
WHERE ` + claimableSQL + `
  AND t.namespace = $4 AND t.pipeline = $5
ORDER BY t.priority DESC, t.created_at, t.id
LIMIT $3
FOR UPDATE OF t SKIP LOCKED`

// assignSQL assigns the tasks whose ids are in the JSON array $3 to worker $1 at time $2.
const assignSQL = `
UPDATE tasks SET state = 'assigned', worker_id = $1, attempt = attempt + 1, assigned_at = $2, updated_at = $2,
    deadline = CASE WHEN timeout_ms IS NOT NULL THEN $2::timestamptz + timeout_ms * interval '1 millisecond' END
WHERE id IN (SELECT jsonb_array_elements_text($3::jsonb)::uuid)
RETURNING ` + taskColumns

// minRetryIn is the shortest wake-up hint Claim returns.
const minRetryIn = 10 * time.Millisecond

// maxCandidateRounds bounds how often an unscoped claim looks past queues that are at their limits.
const maxCandidateRounds = 3

// queueKey identifies a task queue: the tasks of one stage of one pipeline. Bare tasks have empty namespace and pipeline.
type queueKey struct {
	namespace, pipeline, name string
}

// scopeKey is the "namespace/pipeline" form of the queue's scope that candidateSQL excludes by. Neither part contains a slash.
func (k queueKey) scopeKey() string { return k.namespace + "/" + k.pipeline }

// candidate is a queued task a claim may pick.
type candidate struct {
	id          string
	queue       queueKey
	priority    int
	createdAt   time.Time
	maxParallel int           // zero: unlimited
	rateMax     int           // zero: no rate limit
	ratePeriod  time.Duration // with rateMax
	queuedAt    time.Time     // when the task became claimable: its last move to queued, or its not-before time if later
}

// limited reports whether the task's stage limits how many of its tasks are claimed.
func (c candidate) limited() bool { return c.maxParallel > 0 || c.rateMax > 0 }

// before reports whether c is claimed before o: higher priority first, then oldest.
func (c candidate) before(o candidate) bool {
	if c.priority != o.priority {
		return c.priority > o.priority
	}
	if !c.createdAt.Equal(o.createdAt) {
		return c.createdAt.Before(o.createdAt)
	}
	return c.id < o.id
}

// sortCandidates puts the candidates in claim order.
func sortCandidates(candidates []candidate) {
	slices.SortFunc(candidates, func(a, b candidate) int {
		switch {
		case a.before(b):
			return -1
		case b.before(a):
			return 1
		default:
			return 0
		}
	})
}

// windowKey identifies a rate limit window: the claims of one queue within one period.
type windowKey struct {
	queue  queueKey
	period time.Duration
}

// window is the number of claims in a rate limit window and the oldest of them.
type window struct {
	count  int
	oldest time.Time
}

// usage is how much of its limits each limited stage queue has used when a claim starts.
type usage struct {
	now      time.Time
	assigned map[queueKey]int // tasks assigned per queue
	windows  map[windowKey]window
}

// pickCandidates walks the candidates in claim order and picks up to free of them. A candidate is
// skipped while the number of assigned tasks of its queue, counting the picks so far, has reached its
// maxParallel, or while the claims of its queue within its rate limit period, counting the picks so far,
// have reached its rate limit. u is updated with the picks. rateFreeAt is the earliest time a candidate
// blocked by a rate limit becomes claimable; it is zero when none was.
func pickCandidates(sorted []candidate, free int, u *usage) (picked []candidate, rateFreeAt time.Time) {
	for _, c := range sorted {
		if len(picked) == free {
			break
		}
		if c.maxParallel > 0 && u.assigned[c.queue] >= c.maxParallel {
			continue
		}
		key := windowKey{c.queue, c.ratePeriod}
		if c.rateMax > 0 {
			w := u.windows[key]
			if w.count >= c.rateMax {
				if at := w.oldest.Add(c.ratePeriod); rateFreeAt.IsZero() || at.Before(rateFreeAt) {
					rateFreeAt = at
				}
				continue
			}
			if w.count == 0 {
				w.oldest = u.now
			}
			w.count++
			u.windows[key] = w
		}
		u.assigned[c.queue]++
		picked = append(picked, c)
	}
	return picked, rateFreeAt
}

// Claim assigns queued tasks the worker handles, highest priority and then oldest first, up to its free capacity, the
// maxParallel and rateLimit of the stages, skipping paused stage queues. A scoped worker is offered the tasks of its
// pipeline only; an unscoped one the tasks of its task names in every scope. When it assigns nothing although
// the worker has free capacity, retryIn says when something may become claimable without a notification:
// a task waiting for its not-before time, a pause that ends, a rate limit window that frees a claim
// (zero: nothing of that kind is waiting).
// It returns ErrWorkerNotFound for an unknown worker and ErrWorkerDraining for a worker that was told to drain.
func (s *Store) Claim(ctx context.Context, workerID string) (claimed []Task, retryIn time.Duration, err error) {
	var wasDraining bool
	var waits []time.Duration
	err = database.InTx(ctx, s.db, func(tx *sql.Tx) error {
		now := s.now()
		// The row lock taken here serializes concurrent polls of one worker.
		var capacity int
		var namesJSON []byte
		var draining bool
		var scopeNamespace, scopePipeline sql.Null[string]
		err := tx.QueryRowContext(ctx,
			`UPDATE workers SET last_seen_at = $2 WHERE id = $1 RETURNING capacity, task_names, draining, scope_namespace, scope_pipeline`, workerID, now).
			Scan(&capacity, &namesJSON, &draining, &scopeNamespace, &scopePipeline)
		if errors.Is(err, sql.ErrNoRows) {
			return ErrWorkerNotFound
		}
		if err != nil {
			return fmt.Errorf("touch worker: %w", err)
		}
		if draining {
			wasDraining = true // committed, so that the poll still counts as a sign of life
			return nil
		}
		var scope *Scope
		if scopeNamespace.Valid {
			scope = &Scope{Namespace: scopeNamespace.V, Pipeline: scopePipeline.V}
		}
		var names []string
		if err := json.Unmarshal(namesJSON, &names); err != nil {
			return fmt.Errorf("task names: %w", err)
		}

		var active int
		err = tx.QueryRowContext(ctx,
			`SELECT count(*) FROM tasks WHERE worker_id = $1 AND state = 'assigned'`, workerID).Scan(&active)
		if err != nil {
			return fmt.Errorf("count active: %w", err)
		}
		free := capacity - active
		if free <= 0 {
			return nil
		}

		candidates, err := selectCandidates(ctx, tx, names, scope, now, free)
		if err != nil {
			return err
		}
		u, err := loadUsage(ctx, tx, candidates, now)
		if err != nil {
			return err
		}
		picked, rateFreeAt := pickCandidates(candidates, free, u)
		if len(picked) > 0 {
			claimed, err = assign(ctx, tx, workerID, now, picked)
			if err != nil {
				return err
			}
			waits = make([]time.Duration, len(picked))
			for i, c := range picked {
				waits[i] = max(now.Sub(c.queuedAt), 0)
			}
			if err := logRateClaims(ctx, tx, now, picked); err != nil {
				return err
			}
			return s.appendEvents(ctx, tx, assignedEvents(claimed))
		}

		wake := rateFreeAt
		pauseEnd, err := nextPauseEnd(ctx, tx, names, scope, now)
		if err != nil {
			return err
		}
		if !pauseEnd.IsZero() && (wake.IsZero() || pauseEnd.Before(wake)) {
			wake = pauseEnd
		}
		var due sql.Null[time.Time]
		err = tx.QueryRowContext(ctx, `
			SELECT min(t.not_before) FROM tasks t
			WHERE t.state = 'queued' AND t.not_before > $2
			  AND t.name IN (SELECT jsonb_array_elements_text(w.task_names) FROM workers w WHERE w.id = $1)
			  AND ($3::text IS NULL OR (t.namespace = $3 AND t.pipeline = $4))`,
			workerID, now, scopeNamespace, scopePipeline).Scan(&due)
		if err != nil {
			return fmt.Errorf("next due task: %w", err)
		}
		if due.Valid && (wake.IsZero() || due.V.Before(wake)) {
			wake = due.V
		}
		if !wake.IsZero() {
			retryIn = max(wake.Sub(now), minRetryIn)
		}
		return nil
	})
	if errors.Is(err, ErrWorkerNotFound) {
		return nil, 0, err
	}
	if err != nil {
		return nil, 0, fmt.Errorf("workers: claim: %w", err)
	}
	if wasDraining {
		return nil, 0, ErrWorkerDraining
	}
	s.obs.claimed(ctx, claimed, waits)
	return claimed, retryIn, nil
}

// nextPauseEnd returns when the first pause of the worker's queues that is running at now ends; zero when none is.
// A scoped worker looks at the queues of its pipeline only.
func nextPauseEnd(ctx context.Context, tx *sql.Tx, names []string, scope *Scope, now time.Time) (time.Time, error) {
	namesJSON, err := json.Marshal(names)
	if err != nil {
		return time.Time{}, fmt.Errorf("next pause: %w", err)
	}
	var namespace, pipeline sql.Null[string]
	if scope != nil {
		namespace, pipeline = sql.Null[string]{V: scope.Namespace, Valid: true}, sql.Null[string]{V: scope.Pipeline, Valid: true}
	}
	var until sql.Null[time.Time]
	err = tx.QueryRowContext(ctx, `
		SELECT min(paused_until) FROM stage_queues
		WHERE paused_until > $1 AND name IN (SELECT jsonb_array_elements_text($2::jsonb))
		  AND ($3::text IS NULL OR (namespace = $3 AND pipeline = $4))`, now, namesJSON, namespace, pipeline).Scan(&until)
	if err != nil {
		return time.Time{}, fmt.Errorf("next pause: %w", err)
	}
	return until.V, nil
}

// selectCandidates returns the claimable candidates for the task names in claim order, locking them: up to free
// per task name and, for a worker that is not scoped, per round. Queues of different scopes can share a task name
// and have different limits, so for such a worker the first free candidates of a name may all sit in queues that are
// at their limits and hide the claimable ones behind them; the queues found at their limits are left out of
// the next round.
func selectCandidates(ctx context.Context, tx *sql.Tx, names []string, scope *Scope, now time.Time, free int) ([]candidate, error) {
	var all []candidate
	excluded := map[string][]string{} // by task name: the "namespace/pipeline" queues to leave out
	for round := 0; round < maxCandidateRounds && len(names) > 0; round++ {
		var full []string // names whose result may hide further candidates
		for _, name := range names {
			batch, err := queryCandidates(ctx, tx, name, scope, now, free, excluded[name])
			if err != nil {
				return nil, err
			}
			all = append(all, batch...)
			if len(batch) == free {
				full = append(full, name)
			}
		}
		if scope != nil || len(full) == 0 || round+1 == maxCandidateRounds {
			break
		}
		blocked, err := blockedQueues(ctx, tx, all, now)
		if err != nil {
			return nil, err
		}
		names = names[:0:0]
		for _, name := range full {
			for _, q := range blocked {
				if q.name == name && !slices.Contains(excluded[name], q.scopeKey()) {
					excluded[name] = append(excluded[name], q.scopeKey())
					if !slices.Contains(names, name) {
						names = append(names, name)
					}
				}
			}
		}
	}
	sortCandidates(all)
	return all, nil
}

// queryCandidates returns up to free claimable candidates of one task name, locking them.
func queryCandidates(ctx context.Context, tx *sql.Tx, name string, scope *Scope, now time.Time, free int, excluded []string) ([]candidate, error) {
	var rows *sql.Rows
	var err error
	if scope != nil {
		rows, err = tx.QueryContext(ctx, scopedCandidateSQL, name, now, free, scope.Namespace, scope.Pipeline)
	} else {
		excludedJSON, jerr := json.Marshal(append([]string{}, excluded...))
		if jerr != nil {
			return nil, fmt.Errorf("candidates of %s: %w", name, jerr)
		}
		rows, err = tx.QueryContext(ctx, candidateSQL, name, now, free, excludedJSON)
	}
	if err != nil {
		return nil, fmt.Errorf("candidates of %s: %w", name, err)
	}
	defer rows.Close()
	var out []candidate
	for rows.Next() {
		c := candidate{queue: queueKey{name: name}}
		var maxParallel, rateMax sql.Null[int]
		var ratePeriodMS sql.Null[int64]
		var updatedAt time.Time
		var notBefore sql.Null[time.Time]
		if err := rows.Scan(&c.id, &c.queue.namespace, &c.queue.pipeline, &c.priority, &c.createdAt, &maxParallel, &rateMax, &ratePeriodMS, &updatedAt, &notBefore); err != nil {
			return nil, fmt.Errorf("candidates of %s: scan: %w", name, err)
		}
		c.maxParallel, c.rateMax = maxParallel.V, rateMax.V
		c.ratePeriod = time.Duration(ratePeriodMS.V) * time.Millisecond
		c.queuedAt = updatedAt
		if notBefore.Valid && notBefore.V.After(updatedAt) {
			c.queuedAt = notBefore.V
		}
		out = append(out, c)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("candidates of %s: %w", name, err)
	}
	return out, nil
}

// blockedQueues returns the queues of candidates that have a candidate the limits would skip, going by the usage
// read now without a lock. It only decides which queues to look past; Claim picks under the lock.
func blockedQueues(ctx context.Context, tx *sql.Tx, candidates []candidate, now time.Time) ([]queueKey, error) {
	u, err := queueUsage(ctx, tx, candidates, now)
	if err != nil {
		return nil, err
	}
	sorted := slices.Clone(candidates)
	sortCandidates(sorted)
	picked, _ := pickCandidates(sorted, len(sorted), u)
	pickedIDs := make(map[string]bool, len(picked))
	for _, c := range picked {
		pickedIDs[c.id] = true
	}
	var blocked []queueKey
	for _, c := range sorted {
		if !pickedIDs[c.id] && !slices.Contains(blocked, c.queue) {
			blocked = append(blocked, c.queue)
		}
	}
	return blocked, nil
}

// loadUsage locks the stage_queues rows of the queues that have a limited candidate, in key order, so that
// limited claims of a queue are serialized across workers and replicas, and reads how much of its limits each of
// those queues has used.
func loadUsage(ctx context.Context, tx *sql.Tx, candidates []candidate, now time.Time) (*usage, error) {
	limited := limitedQueues(candidates)
	if len(limited) > 0 {
		keys, err := json.Marshal(queueRecords(limited))
		if err != nil {
			return nil, fmt.Errorf("limited queues: %w", err)
		}
		if _, err := tx.ExecContext(ctx, `
			INSERT INTO stage_queues (namespace, pipeline, name)
			SELECT e.namespace, e.pipeline, e.name FROM jsonb_to_recordset($1::jsonb) AS e(namespace text, pipeline text, name text)
			ON CONFLICT (namespace, pipeline, name) DO NOTHING`, keys); err != nil {
			return nil, fmt.Errorf("create queue rows: %w", err)
		}
		// The ORDER BY is the lock order of every claim; claims that lock queues in another order could deadlock.
		if _, err := tx.ExecContext(ctx, `
			SELECT 1 FROM stage_queues q
			JOIN jsonb_to_recordset($1::jsonb) AS e(namespace text, pipeline text, name text)
			  ON q.namespace = e.namespace AND q.pipeline = e.pipeline AND q.name = e.name
			ORDER BY q.namespace, q.pipeline, q.name FOR UPDATE OF q`, keys); err != nil {
			return nil, fmt.Errorf("lock queue rows: %w", err)
		}
	}
	return queueUsage(ctx, tx, candidates, now)
}

// limitedQueues returns the distinct queues of the limited candidates.
func limitedQueues(candidates []candidate) []queueKey {
	var limited []queueKey
	for _, c := range candidates {
		if c.limited() && !slices.Contains(limited, c.queue) {
			limited = append(limited, c.queue)
		}
	}
	return limited
}

// queueRecords is the JSON form of queue keys that jsonb_to_recordset reads.
func queueRecords(queues []queueKey) []map[string]string {
	out := make([]map[string]string, len(queues))
	for i, q := range queues {
		out[i] = map[string]string{"namespace": q.namespace, "pipeline": q.pipeline, "name": q.name}
	}
	return out
}

// queueUsage reads how much of its limits each limited queue of the candidates has used at now.
func queueUsage(ctx context.Context, tx *sql.Tx, candidates []candidate, now time.Time) (*usage, error) {
	u := &usage{now: now, assigned: map[queueKey]int{}, windows: map[windowKey]window{}}
	for _, q := range limitedQueues(candidates) {
		var n int
		if err := tx.QueryRowContext(ctx, `
			SELECT count(*) FROM tasks
			WHERE name = $1 AND COALESCE(namespace, '') = $2 AND COALESCE(pipeline, '') = $3 AND state = 'assigned'`,
			q.name, q.namespace, q.pipeline).Scan(&n); err != nil {
			return nil, fmt.Errorf("count assigned of %s: %w", q.name, err)
		}
		u.assigned[q] = n
	}
	for _, c := range candidates {
		key := windowKey{c.queue, c.ratePeriod}
		if _, loaded := u.windows[key]; c.rateMax == 0 || loaded {
			continue
		}
		var w window
		var oldest sql.Null[time.Time]
		err := tx.QueryRowContext(ctx, `
			SELECT count(*), min(claimed_at) FROM task_claims
			WHERE namespace = $1 AND pipeline = $2 AND name = $3
			  AND claimed_at > $4::timestamptz - $5::bigint * interval '1 millisecond'`,
			c.queue.namespace, c.queue.pipeline, c.queue.name, now, c.ratePeriod.Milliseconds()).Scan(&w.count, &oldest)
		if err != nil {
			return nil, fmt.Errorf("count claims of %s: %w", c.queue.name, err)
		}
		w.oldest = oldest.V
		u.windows[key] = w
	}
	return u, nil
}

// assign assigns the picked tasks to the worker and returns them in pick order.
func assign(ctx context.Context, tx *sql.Tx, workerID string, now time.Time, picked []candidate) ([]Task, error) {
	ids := make([]string, len(picked))
	order := make(map[string]int, len(picked))
	for i, c := range picked {
		ids[i] = c.id
		order[c.id] = i
	}
	idsJSON, err := json.Marshal(ids)
	if err != nil {
		return nil, fmt.Errorf("assign: %w", err)
	}
	rows, err := tx.QueryContext(ctx, assignSQL, workerID, now, idsJSON)
	if err != nil {
		return nil, fmt.Errorf("assign: %w", err)
	}
	defer rows.Close()
	tasks := make([]Task, 0, len(picked))
	for rows.Next() {
		t, err := scanTask(rows)
		if err != nil {
			return nil, fmt.Errorf("assign: scan: %w", err)
		}
		tasks = append(tasks, t)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("assign: %w", err)
	}
	slices.SortFunc(tasks, func(a, b Task) int { return order[a.ID] - order[b.ID] })
	return tasks, nil
}

// logRateClaims records one task_claims row for every picked task whose stage has a rate limit.
func logRateClaims(ctx context.Context, tx *sql.Tx, now time.Time, picked []candidate) error {
	type claim struct {
		Namespace string `json:"namespace"`
		Pipeline  string `json:"pipeline"`
		Name      string `json:"name"`
		PeriodMS  int64  `json:"period_ms"`
	}
	var claims []claim
	for _, c := range picked {
		if c.rateMax > 0 {
			claims = append(claims, claim{c.queue.namespace, c.queue.pipeline, c.queue.name, c.ratePeriod.Milliseconds()})
		}
	}
	if len(claims) == 0 {
		return nil
	}
	body, err := json.Marshal(claims)
	if err != nil {
		return fmt.Errorf("log claims: %w", err)
	}
	_, err = tx.ExecContext(ctx, `
		INSERT INTO task_claims (namespace, pipeline, name, claimed_at, expires_at)
		SELECT e.namespace, e.pipeline, e.name, $1::timestamptz, $1::timestamptz + e.period_ms * interval '1 millisecond'
		FROM jsonb_to_recordset($2::jsonb) AS e(namespace text, pipeline text, name text, period_ms bigint)`, now, body)
	if err != nil {
		return fmt.Errorf("log claims: %w", err)
	}
	return nil
}

// PruneClaims deletes the rate limit log entries whose window has passed and returns how many it deleted.
func (s *Store) PruneClaims(ctx context.Context) (int64, error) {
	res, err := s.db.ExecContext(ctx, `DELETE FROM task_claims WHERE expires_at < $1`, s.now())
	if err != nil {
		return 0, fmt.Errorf("workers: prune claims: %w", err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return 0, fmt.Errorf("workers: prune claims: %w", err)
	}
	return n, nil
}
