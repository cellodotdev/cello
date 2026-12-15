<!-- Copy to docs/upgrade-notes/v<version>.md and replace every vX.Y.Z and delete this comment; `make release-check` rejects notes that still contain vX.Y.Z. -->
# cello vX.Y.Z upgrade notes

## Compatibility

| Component | Version |
| --- | --- |
| Orchestrator and chart | X.Y.Z |
| Worker protocol served | 1.0, 1.1 |
| Orchestrator API | /v1 |
| CRD | cello.dev/v1alpha1 |
| Kubernetes | supported 1.35 to 1.37, tested 1.37 |
| Postgres | 17 and 18 |
| SDKs tested | cello-sdk-go v0.4.0, @cellodotdev/cello-sdk 0.3.0 |

## Breaking changes

None.

## Deprecations

None.

## Removals

None.

## Database migrations

None.

<!-- List each new migration and its expand/contract phase. -->

## CRD changes

None.

## Upgrade steps

None.

## Rollback

None.
