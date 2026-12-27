# ADR 0010: On local Kubernetes, the services run in k3d and the datastores stay in docker-compose

- Status: Accepted
- Date: 2026-12-27
- Phase: 7

## Context

Phase 7 runs the system on a local Kubernetes cluster (k3d: k3s, a small Kubernetes, running inside
Docker containers). The 5 services clearly go into the cluster: they are what the phase is about
(Deployments, probes, rolling updates, a pod dying in the middle of a saga).

The datastores are a choice. They are 4 Postgres, Redpanda, Redis and Grafana LGTM. The prompt
allows two options and asks for the simpler one:

1. **StatefulSets in the cluster.** One StatefulSet, Service and PersistentVolumeClaim per
   datastore. Redpanda also needs its listener addresses worked out again for in-cluster names.
   That is 7 more sets of manifests, plus storage settings, all of them a second copy of what
   `infra/docker-compose.yml` already describes.
2. **Stay in docker-compose, reached from the cluster.** `make infra-up` already starts exactly
   these containers, with health checks.

The usual problem with option 2 is addresses. Redpanda advertises `localhost:19092` to the host.
Inside a pod, `localhost` is the pod itself, so a pod using that address would fail.

## Decision

Option 2, with one twist: **the k3d cluster is created on the compose Docker network**
(`k3d cluster create ... --network reservation-platform_default`).

- The k3d node container then sits on the same network as `postgres-inventory`, `redpanda`, `redis`
  and `lgtm`. k3d forwards the pods' DNS lookups to Docker's DNS, so a pod resolves those names
  just like a compose container does.
- So the pods use the **internal** addresses compose containers already use:
  `jdbc:postgresql://postgres-inventory:5432/inventory`, `redpanda:9092` (Redpanda's internal
  listener), `redis`, `http://lgtm:4318`. No new Redpanda listener and no host ports.
- In the cluster, the services keep their compose names (`inventory-service`,
  `reservation-service`) as Kubernetes Service names. The gateway's routes and the availability
  client therefore take the same values as in compose.
- `make k3d-up` removes the 5 compose *service* containers first. If they kept running, they would
  join the same Kafka consumer groups as the pods and take some of the partitions, and the compose
  gateway would hold port 8080.

## Consequences

- **Good:** one definition of each datastore (compose), so the k3d and compose runs share the same
  databases and the same Grafana. The manifests in `infra/k8s/` contain only what Phase 7 teaches.
  Deleting and recreating the cluster loses no data.
- **Good:** a smaller cluster. A local-path PersistentVolume for 4 Postgres would add disk setup
  and teach nothing new here.
- **Cost:** the cluster depends on the compose network. Run `make k3d-down` before `make down`,
  because Docker cannot remove a network that still has containers attached.
- **Cost:** on a fresh cluster, pods can start before CoreDNS (the cluster's DNS server) is ready.
  They then fail to resolve `postgres-*` and are restarted. `make k3d-up` waits for CoreDNS before
  applying the manifests. This happened on the first run.
- **Not a production pattern.** In production the databases would be managed services (for
  example RDS), reached by a DNS name in a ConfigMap. That is the same shape as here: the
  services read their database URL from `<service>-config`; only the value changes.
- **The AWS subset is different on purpose.** One EC2 box has no docker-compose stack, so
  `infra/k8s/aws` runs its one Postgres and Redis inside k3s, as a minimal StatefulSet and
  Deployment. See `docs/deployment.md`.
