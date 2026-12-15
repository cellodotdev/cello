# 0007. Payloads by reference (claim check)

- Status: Accepted
- Date: 2026-12-06

## Context

Every payload (run input, task input, task output) is a `jsonb` value in Postgres and travels in HTTP bodies capped at 1 MiB (ADR-0002). Fan-in stages combine the outputs of up to thousands of tasks, and callers of the trigger endpoint send documents of several MiB, so both hit the cap. ADR-0001 planned S3-compatible storage (RustFS in dev) for large payloads; this ADR decides how.

## Decision

| Area | Decision | Rationale |
| --- | --- | --- |
| Pattern | Claim check: a payload larger than the inline limit is stored as an object and travels as its key. The database column holds JSON `null` and the key sits in a `*_ref` column (`runs.input_ref`, `tasks.input_ref`, `tasks.output_ref`). | Rows stay small and every existing reader keeps working on `null`. |
| Client | `github.com/minio/minio-go/v7` (the dependency allowlist in `.golangci.yml` and its three depguard rules gain it). | A maintained S3 client with path-style addressing and static credentials that works against RustFS, MinIO and AWS; the standard library has no SigV4 client. `internal/platform/objectstore` wraps it in four calls (`New`, `Put`, `Get`, `Delete`), so the dependency is confined to one leaf package. |
| Who talks to storage | Only the orchestrator. Workers read an input with `GET /v1/workers/{id}/tasks/{taskId}/input` and upload an output with `PUT .../output`; the orchestrator streams the bytes. | Workers already need only `CELLO_ORCHESTRATOR_URL` (ADR-0002); they hold no storage credentials and no presigned URLs, and the orchestrator enforces the size limit. The cost is that payload bytes pass through the orchestrator. |
| Thresholds | `MAX_BODY_BYTES` (default 1 MiB) is the inline limit: the largest request body and the largest input the engine builds that stays inline. `MAX_PAYLOAD_BYTES` (default 16 MiB, from `MAX_BODY_BYTES` to 1 GiB) is the largest payload accepted by reference. Object storage is optional (`S3_ENDPOINT` empty switches it off and everything behaves as before). | One limit decides inline versus reference everywhere; the larger one protects the orchestrator from unbounded uploads. |
| Object keys | Trigger input `inputs/<32 hex characters from crypto/rand>`; engine-built task input `runs/<runID>/<stageIndex>/<batchIndex>`; task output `tasks/<taskID>/output`. | Random keys for input the caller controls; derived keys for everything else so that retries overwrite instead of leaking. A worker's `outputRef` must equal its task's key. |
| Engine | A stage whose input is a previous output passes the reference on unchanged. Fan-out and fan-in read every referenced output, build the inputs as before and store each one larger than the inline limit. A missing object fails the run (`stage X: a payload of stage Y is missing from object storage`). | Plain stages never read the object; only the stages that must combine or split data do. |
| Missing input at the worker | `GET .../input` answers 404 `payload_not_found` and ends the task `failed` without a retry. | A retry cannot bring the object back; one implementation instead of one per client. |
| Deletion | The run pruner (ADR-0006) deletes the objects its runs and tasks referenced after their rows are gone, best effort; a trigger input that no run uses is deleted at once. | Retention already decides when a run is history. |
| Credentials | The orchestrator reads `S3_ACCESS_KEY_ID` and `S3_SECRET_ACCESS_KEY` from a Secret (`rustfs-credentials` in the dev manifests). | No credentials in manifests except the committed dev Secret. |

## Consequences

- Payload bytes pass through the orchestrator: worker uploads and input reads are streamed, but a fan-out or fan-in stage reads the whole objects it combines into memory.
- Workers learn `maxInlineBytes` and `maxPayloadBytes` from the register response and must handle `inputRef`; protocol v1 stays compatible because the new fields are only present when object storage is on and unknown fields are ignored.
- An upload by a task that then fails or is retried leaves its object under the task's key: the next upload overwrites it. If the task never succeeds the object stays until the object store's own lifecycle removes it, because the pruner only knows the keys that rows reference. This is rare and small.
- Dependency added: `github.com/minio/minio-go/v7` and its transitive modules.
