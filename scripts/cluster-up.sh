#!/usr/bin/env bash
# Idempotent: local registry + kind cluster "cello" that pulls from it.
# The registry lets Tilt push worker and orchestrator images instead of running `kind load`.
set -euo pipefail
cd "$(dirname "$0")/.."
reg_name=kind-registry
reg_port=5001
case "$(docker inspect -f '{{.State.Running}}' "$reg_name" 2>/dev/null || echo missing)" in
  true) ;;
  false) docker start "$reg_name" >/dev/null ;;
  *) docker run -d --restart=always -p "127.0.0.1:${reg_port}:5000" --network bridge --name "$reg_name" registry:3.1.2 >/dev/null ;;
esac
kind get clusters | grep -qx cello || kind create cluster --config deploy/kind/cluster.yaml
for node in $(kind get nodes --name cello); do
  docker exec "$node" mkdir -p "/etc/containerd/certs.d/localhost:${reg_port}"
  printf '[host."http://%s:5000"]\n' "$reg_name" | docker exec -i "$node" cp /dev/stdin "/etc/containerd/certs.d/localhost:${reg_port}/hosts.toml"
done
if [ "$(docker inspect -f '{{json .NetworkSettings.Networks.kind}}' "$reg_name")" = null ]; then
  docker network connect kind "$reg_name"
fi
kubectl --context kind-cello apply -f deploy/kind/local-registry-hosting.yaml
