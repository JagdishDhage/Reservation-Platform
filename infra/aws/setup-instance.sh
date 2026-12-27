#!/usr/bin/env bash
# Phase 7, AWS subset. Runs ON the EC2 instance (deploy.sh copies it there and runs it with sudo).
# Safe to run twice.
set -euo pipefail

# 1. Swap. 1 GiB of RAM is not enough for k3s + 2 JVMs + Postgres + Redis at their peaks (JVM
#    startup, a rolling update's extra pod). Swap makes it slow instead of OOM-killed.
if ! swapon --show | grep -q /swapfile; then
  fallocate -l 2G /swapfile
  chmod 600 /swapfile
  mkswap /swapfile
  swapon /swapfile
  echo '/swapfile none swap sw 0 0' >> /etc/fstab
fi

# 2. k3s: a single-binary Kubernetes. Traefik (ingress) and metrics-server are switched off to
#    save memory: the gateway Service (type LoadBalancer) is reached on port 8080 directly through
#    k3s' built-in ServiceLB.
if ! command -v k3s > /dev/null; then
  curl -sfL https://get.k3s.io | INSTALL_K3S_EXEC="server --disable=traefik --disable=metrics-server --write-kubeconfig-mode=644" sh -
fi

# 3. Wait until the node is Ready and the cluster DNS is up (see docs/adr/0010 for why).
until k3s kubectl get nodes 2> /dev/null | grep -q ' Ready'; do sleep 3; done
k3s kubectl -n kube-system rollout status deployment/coredns --timeout=180s
free -m
