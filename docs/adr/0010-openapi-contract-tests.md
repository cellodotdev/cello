# 0010. Contract tests against the OpenAPI files

- Status: Accepted
- Date: 2026-12-06

## Context

`docs/protocol/orchestrator-v1.openapi.yaml` and `docs/protocol/worker-v1.openapi.yaml` are the API contract for
clients and workers in any language. Nothing ties them to the handlers, so a route, a status code or a response field
can change in one and not the other.

## Decision

Both modules get a `TestContract` that serves every documented operation and status through the real routes and
checks the answer against the spec. The tooling is stdlib only:

- The specs are checked structurally (`contract.Parse`): OpenAPI 3.1 header, unique `operationId`s, path
  placeholders equal to the declared path parameters, local `$ref`s that resolve, JSON-only content, and every
  media-type example valid against its schema.
- Response bodies are validated by an in-repo validator for the JSON Schema subset the specs use. YAML is decoded
  with `k8s.io/apimachinery/pkg/util/yaml`, which is already a dependency and allowed for module packages.
- A keyword the validator does not implement fails the test, so the subset cannot silently under-validate.
- Objects are not left open: a response or example that carries a property its schema (with the schemas it composes through `$ref`, `allOf`, `oneOf` and `anyOf`) does not declare fails, so a renamed optional field or an undocumented one cannot pass. Free-form objects (no declared property) and schemas that set `additionalProperties` are exempt.
- Each module lists its routes (`routes(Deps)`); the test fails for a route without an operation, an operation
  without a route, and a documented status that no case produces.

Considered and rejected: `pb33f/libopenapi` with `libopenapi-validator` (full 3.1 support, large transitive tree) and
`getkin/kin-openapi` (built around 3.0).

## Consequences

- No new dependency and no change to the depguard rules.
- A spec that starts using a new schema keyword must extend the validator in the same change.
- A new route or status code needs its spec entry and a contract case, or `make test` fails.
