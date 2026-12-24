# Phase 7: Kubernetes + AWS subset (optional, only after phases 0 to 6 are solid)

---

Read `CLAUDE.md` and the Deployment section of `docs/01-architecture.md`. Do ONLY Phase 7.

**Goal:** run the system on local Kubernetes, and a SMALL subset on a single free-tier EC2 box. Be honest about scope.

**Tasks**
1. Dockerfiles per service (multi-stage, non-root, small JRE image). Image build in CI.
2. `infra/k8s/`: Deployments, Services, ConfigMaps, Secrets (dev values), readiness and liveness probes using actuator health groups, resource requests and limits. Plain manifests or Kustomize; no Helm needed.
3. `make k3d-up`: creates a local k3d cluster, loads images, applies manifests. Postgres, Redpanda and Redis run as simple StatefulSets or stay in docker-compose and are reached from the cluster; pick the simpler option and write an ADR.
4. Demo: rolling update with zero failed requests under k6 load; kill a pod during load and show the saga still completes (this ties back to the outbox).
5. **AWS subset:** a script and README to run k3s on ONE free-tier EC2 instance with only 2 services (gateway + reservation) plus a managed or containerized datastore as memory allows. Note clearly that 5 services + Redpanda + 4 Postgres will not fit free-tier memory. Provide teardown steps to avoid charges.
6. `docs/deployment.md`: exactly what ran where, with the honest wording for the resume.

**Do not:** claim EKS, autoscaling, or managed Kafka. Do not leave cloud resources running.

**Definition of Done:** per `CLAUDE.md`. `docs/phase-7-notes.md` explains pods, services, probes and rolling updates in plain language, tied to this project.
