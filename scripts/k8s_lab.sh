#!/usr/bin/env bash
# Kubernetes lab on kind: PostgreSQL + API from k8s/*.yaml. Evidence -> docs/evidence/k8s/
# Needs: docker, kind, kubectl. Secrets: copies k8s/20-secret.example.yaml to the git-ignored k8s/20-secret.yaml.
set -Eeuo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."
ev=docs/evidence/k8s; mkdir -p "$ev"; ns=retail-dwh; cluster=retail
for t in docker kind kubectl; do command -v "$t" >/dev/null || { echo "missing tool: $t" >&2; exit 10; }; done
{
  echo "# captured_at_utc=$(date -u +%FT%TZ)"
  set -x
  kind get clusters | grep -qx "$cluster" || kind create cluster --name "$cluster"
  docker pull postgres:16.6            # behind a blocked Docker Hub: see k8s/README.md (mirror)
  docker build -f docker/Dockerfile -t retail-api:1.0.0 .
  for img in postgres:16.6 retail-api:1.0.0; do docker save "$img" | docker exec -i "${cluster}-control-plane" ctr -n k8s.io images import --platform linux/amd64 -; done
  kubectl apply -f k8s/00-namespace.yaml -f k8s/10-configmap.yaml
  kubectl -n "$ns" create configmap retail-initdb --from-file=docker/initdb/01_init.sh --dry-run=client -o yaml | kubectl apply -f -
  kubectl -n "$ns" create configmap retail-sql --from-file=sql/00_common.sql --dry-run=client -o yaml | kubectl apply -f -
  [[ -f k8s/20-secret.yaml ]] || cp k8s/20-secret.example.yaml k8s/20-secret.yaml
  kubectl apply -f k8s/20-secret.yaml -f k8s/30-postgres.yaml -f k8s/40-api.yaml
  kubectl -n "$ns" rollout status statefulset/postgres --timeout=180s
  kubectl -n "$ns" rollout status deployment --timeout=45s || true
  set +x
  echo; echo '$ kubectl get pods,svc,pvc'; kubectl -n "$ns" get pods,svc,pvc -o wide
  echo; echo '$ kubectl logs statefulset/postgres (tail)'; kubectl -n "$ns" logs statefulset/postgres --tail=30
  echo; echo '$ kubectl describe pods'; kubectl -n "$ns" describe pods
} 2>&1 | tee "$ev/k8s_lab.txt"
kubectl -n "$ns" get pods -o wide > "$ev/get_pods.txt"
kubectl -n "$ns" describe pods > "$ev/describe.txt"
kubectl -n "$ns" logs statefulset/postgres --tail=100 > "$ev/postgres_logs.txt" || true
echo "evidence in $ev (cleanup: kind delete cluster --name $cluster)"
