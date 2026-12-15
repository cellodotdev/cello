# CelloNoLeader

Severity: critical. Group: `cello.engine`. Catalog: [docs/alerts/catalog.md](../alerts/catalog.md).

## Meaning

No orchestrator replica has held the leader election Lease for 2 minutes: `leader_election_master_status` is 0 on every scraped replica. The Lease is `<fullname>-leader` in the release namespace. There is no series when `LEADER_ELECTION` is off or no pod is scraped; `CelloOrchestratorUnavailable` covers the second case.

## Impact

Nothing that runs on the leader happens: no scheduled run starts, no running run advances, no worker or task expires, nothing is pruned and no Pipeline is reconciled (worker Deployments are not created or scaled). Every replica still serves the API, so workers keep polling, heartbeating and reporting results; tasks that finish wait for the engine.

## Diagnosis

1. `kubectl -n <namespace> get lease <fullname>-leader -o yaml`: `holderIdentity` names the last leader and `renewTime` shows when it last renewed. A `renewTime` older than `leaseDurationSeconds` means nobody renews.
2. `kubectl -n <namespace> logs deploy/<release>` on every replica for `leader election lost`, `failed to renew lease` or forbidden errors on `leases`.
3. `kubectl -n <namespace> get role,rolebinding <fullname>`: the Role must grant get, create, update and patch on `leases` and create and patch on `events`, bound to the orchestrator's ServiceAccount.
4. The reachability of the Kubernetes API server from the pods (`NetworkPolicy` egress rules when `networkPolicy.egress.enabled` is set, API server availability).
5. `kubectl -n <namespace> get pods`: replicas that are not Running cannot take the lease.

## Remediation

- Missing or wrong RBAC: restore the Role and RoleBinding (`leaderElection` and the chart's RBAC templates render them) and let the replicas retry; the next election takes at most `LEADER_ELECTION_LEASE_DURATION` plus `LEADER_ELECTION_RETRY_PERIOD`.
- An API server or network problem: restore access; replicas retry every `LEADER_ELECTION_RETRY_PERIOD`.
- A stuck replica that holds the Lease but does not renew it: delete that pod; another replica takes the Lease once it expires.
- To silence it for an environment, list it in `alerts.disabled`; to change its severity, set `alerts.severity.CelloNoLeader`.
