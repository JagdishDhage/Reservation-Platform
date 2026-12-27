# AWS subset: 2 services on ONE free-tier EC2 instance with k3s

What this is: gateway + reservation-service, with their own Postgres and Redis, running in k3s
(a single-binary Kubernetes) on one small EC2 instance. It shows that the same images and the same
Deployments from `infra/k8s/services/` run on a real cloud VM.

What this is NOT: the full system. **5 services + Redpanda + 4 Postgres + Grafana do not fit in a
free-tier instance's 1 GiB of memory.** Measured on the laptop: one copy of each of the 5
services takes about 1.5 GiB on its own, the Postgres/Redpanda/Redis containers another 0.6 GiB,
Grafana 1.4 GiB (`docs/deployment.md`). There is no EKS, no autoscaling, no managed Kafka,
and no load balancer service here.

Status in this repo: **NOT RUN** on AWS by the author yet. The scripts were syntax-checked and
the `infra/k8s/aws` manifests were tested on the local k3d cluster (see `docs/deployment.md`).

## What works on the box, and what does not

| Request | Result | Why |
|---|---|---|
| `POST /auth/login` | 200, tokens | the gateway's demo users, JWT signed with a random secret |
| `POST /reservations` | 202, status `PENDING` | reservation row + outbox row in one transaction; Idempotency-Key via Redis and Postgres |
| the reservation afterwards | stays `PENDING` | no Redpanda and no inventory/payment services: the outbox row waits, as designed |
| `GET /slots/...` | 5xx | inventory-service is not deployed |

## Cost and safety

- Choose an instance type the EC2 console marks **"Free tier eligible"** for your account,
  **x86_64** only (t2.micro or t3.micro): the images are built on an x86 laptop.
- Anything your free tier does not cover is billed while the resources exist. That includes the
  public IPv4 address: AWS charges per hour for public IPv4 addresses. Check your account's free
  tier page before you start.
- The security group lets only **your current public IP** in, on ports 22 and 8080.
- Secrets are random per deployment and stay in `infra/aws/.state/` (git-ignored), never in the repo.
- **Run `teardown.sh` when you are done.** It deletes the instance (and its disk), the security
  group and the key pair, then lists anything tagged `Project=reservation-platform` that is
  still there. It keeps `infra/aws/.state/` until that list is empty.

## Steps

Needs: the AWS CLI (logged in with `aws configure`), Docker, kubectl, ssh and openssl. On
Windows, use Git Bash. All commands run from the repo root.

```bash
# 1. Launch: key pair, security group (your IP only), one Ubuntu 24.04 instance, 20 GB disk.
AWS_REGION=eu-central-1 infra/aws/launch.sh            # INSTANCE_TYPE=t2.micro to override

# 2. Deploy: swap + k3s on the box, images streamed over ssh (no registry), secrets, manifests,
#    then one login + one reservation through http://<public-ip>:8080. Several minutes.
infra/aws/deploy.sh

# Look around (the key and IP are in infra/aws/.state):
ssh -i infra/aws/.state/rp-key.pem ubuntu@$(cat infra/aws/.state/public-ip) \
  'sudo k3s kubectl -n reservation-platform get pods; free -m'

# 3. Tear down. Do not skip.
infra/aws/teardown.sh
```

## Teardown by hand (if the script cannot run)

In the EC2 console, region you launched in:
1. Instances: select `reservation-platform`, **Terminate**. Wait for "terminated".
2. Volumes: there should be none tagged `reservation-platform` (the disk is deleted with the
   instance). Delete any that remain.
3. Security Groups: delete `reservation-platform`.
4. Key Pairs: delete `reservation-platform`.
5. Elastic IPs: none are created by these scripts. If you made one, release it: an unattached
   Elastic IP is billed.
6. The next day, check Billing that nothing is accruing.

## Files

| File | Runs on | Does |
|---|---|---|
| `launch.sh` | your machine | creates the tagged key pair, security group and instance |
| `setup-instance.sh` | the instance (via deploy.sh) | 2 GB swap file, k3s without Traefik and metrics-server |
| `deploy.sh` | your machine | images over ssh, Secrets, `infra/k8s/aws`, smoke test |
| `teardown.sh` | your machine | deletes everything tagged, then checks that nothing is left |
| `../k8s/aws/` | applied to k3s | gateway + reservation (1 replica each, smaller memory), Postgres StatefulSet, Redis |
