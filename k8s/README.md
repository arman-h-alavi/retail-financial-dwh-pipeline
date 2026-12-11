# Kubernetes manifests (Person 4 - infrastructure)

Mirrors docker-compose.yml: PostgreSQL 16.6 with logical WAL, plus the API.

## Apply

1. kubectl apply -f k8s/00-namespace.yaml
2. kubectl apply -f k8s/10-configmap.yaml
3. Load the initdb script (too large for a manifest):
   kubectl -n retail-dwh create configmap retail-initdb --from-file=docker/initdb/01_init.sh --dry-run=client -o yaml | kubectl apply -f -
4. cp k8s/20-secret.example.yaml k8s/20-secret.yaml  (then edit real passwords)
5. kubectl apply -f k8s/20-secret.yaml
6. kubectl apply -f k8s/30-postgres.yaml
7. kubectl apply -f k8s/40-api.yaml

## Check

kubectl -n retail-dwh get pods,svc,pvc
kubectl -n retail-dwh logs statefulset/postgres
curl http://NODE_IP:30080/health

## Notes

- 20-secret.yaml is git-ignored; only the .example file is committed.
- Postgres is a StatefulSet with a 5Gi PVC (pgdata), matching the Compose volume.
- API runs as non-root (uid 1000) with readiness/liveness probes on /health.
- DATASET in the ConfigMap selects retail_dev; switch to retail_standard for the
  standard dataset (never mix the two).

## Docker image mirror (Iran)

Docker Hub is often blocked from Iranian networks (HTTP 403). Pull through a
mirror and re-tag to the expected name:

    docker pull docker.arvancloud.ir/library/postgres:16.6
    docker tag  docker.arvancloud.ir/library/postgres:16.6 postgres:16.6

Fallback mirror: docker-mirror.liara.ir/library/postgres:16.6
