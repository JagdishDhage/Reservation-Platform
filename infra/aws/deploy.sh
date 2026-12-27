#!/usr/bin/env bash
# Phase 7, AWS subset, step 2 of 3. Run on YOUR machine after launch.sh. Needs docker, kubectl,
# ssh and openssl. Can be run again to redeploy.
#   1. installs swap + k3s on the instance (setup-instance.sh)
#   2. builds the gateway and reservation-service images locally and streams them into k3s over
#      ssh (docker save | k3s ctr images import): no container registry needed
#   3. creates the Secrets from random values (kept in infra/aws/.state, never committed), applies
#      infra/k8s/aws, waits, and sends one login + one reservation through the gateway
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/../.." && pwd)"
STATE="$ROOT/infra/aws/.state"
IP="$(cat "$STATE/public-ip")"
SSH=(ssh -i "$STATE/rp-key.pem" -o StrictHostKeyChecking=accept-new -o ConnectTimeout=10 "ubuntu@$IP")

echo "== 1. swap + k3s on $IP"
until "${SSH[@]}" true 2> /dev/null; do echo "waiting for ssh..."; sleep 5; done
"${SSH[@]}" 'sudo bash -s' < "$ROOT/infra/aws/setup-instance.sh"

echo "== 2. images"
docker compose -f "$ROOT/infra/docker-compose.yml" build gateway reservation-service
docker save reservation-platform/gateway:dev reservation-platform/reservation-service:dev \
  | gzip | "${SSH[@]}" 'gunzip | sudo k3s ctr images import -'

echo "== 3. secrets and manifests"
# Generated once, then reused: Postgres keeps the password it was first initialised with.
if [ ! -f "$STATE/secrets.env" ]; then
  printf 'JWT=%s\nDB=%s\n' "$(openssl rand -hex 32)" "$(openssl rand -hex 16)" > "$STATE/secrets.env"
  chmod 600 "$STATE/secrets.env"
fi
# shellcheck disable=SC1091
source "$STATE/secrets.env"
KUBE='sudo k3s kubectl -n reservation-platform'
"${SSH[@]}" "sudo k3s kubectl create namespace reservation-platform --dry-run=client -o yaml | sudo k3s kubectl apply -f -"
# create --dry-run | apply = "create, or update if it exists". The values travel over ssh, not
# through a file on disk.
"${SSH[@]}" "$KUBE create secret generic gateway-secrets --from-literal=AUTH_JWT_SECRET=$JWT --dry-run=client -o yaml | $KUBE apply -f -"
"${SSH[@]}" "$KUBE create secret generic reservation-service-secrets --from-literal=SPRING_DATASOURCE_USERNAME=reservation --from-literal=SPRING_DATASOURCE_PASSWORD=$DB --dry-run=client -o yaml | $KUBE apply -f -"
"${SSH[@]}" "$KUBE create secret generic postgres-reservation-secrets --from-literal=POSTGRES_DB=reservation --from-literal=POSTGRES_USER=reservation --from-literal=POSTGRES_PASSWORD=$DB --dry-run=client -o yaml | $KUBE apply -f -"
kubectl kustomize "$ROOT/infra/k8s/aws" | "${SSH[@]}" 'sudo k3s kubectl apply -f -'

echo "== 4. waiting for the pods (a 1 GiB box with swap is slow: several minutes is normal)"
"${SSH[@]}" 'sudo k3s kubectl -n reservation-platform wait --for=condition=Available deployment --all --timeout=600s'
"${SSH[@]}" 'sudo k3s kubectl -n reservation-platform get pods; free -m'

echo "== 5. smoke test through the gateway at http://$IP:8080"
TOKEN="$(curl -fsS -X POST "http://$IP:8080/auth/login" -H 'Content-Type: application/json' \
  -d '{"username":"alice","password":"alice-demo-password"}' | sed -E 's/.*"accessToken":"([^"]+)".*/\1/')"
curl -sS -w '\nHTTP %{http_code}\n' -X POST "http://$IP:8080/reservations" \
  -H "Authorization: Bearer $TOKEN" -H 'Content-Type: application/json' -H "Idempotency-Key: aws-$(date +%s)" \
  -d '{"userId":"11111111-1111-1111-1111-111111111111","slotId":"00000000-0000-0000-0000-000000000001","amountCents":2500}'
echo
echo "Expected: HTTP 202 with status PENDING. It stays PENDING: no broker and no other services here."
echo "When done: infra/aws/teardown.sh"
