# Phase 8: Load report, README, portfolio polish (failure mode 10)

---

Read `CLAUDE.md`, `docs/results/results.md` and every `docs/phase-N-notes.md`. Do ONLY Phase 8.

**Goal:** the repo a hiring manager can understand in 3 minutes, backed by real numbers.

**Tasks**
1. k6 scenarios in `loadtest/`: steady (100 VUs), spike (500 VUs), last-slot race, chaos (30% payment failures plus Redis killed mid-run). Run them. Save raw outputs. Record the machine specs used.
2. Consolidate `docs/results/results.md`: one table per failure mode with naive vs fixed, real numbers, and the exact command to reproduce. Anything not run is `NOT RUN`.
3. Final invariants run: oversold = 0, leaked capacity = 0, duplicate charges = 0, lost events = 0 under chaos.
4. Root `README.md`: one-paragraph pitch, architecture diagram (Mermaid), the 10-failure-mode table with results, how to run in under 5 minutes (`make up`, `make demo-all`), tech list, honest limitations section, and a "what I would change at scale" section.
5. `docs/adr/` index. Make sure every ADR has context, decision, consequences.
6. Tidy: remove dead code, make `make demo-all` and `make test` reliable, make CI badge green.
7. Produce `docs/05-resume-and-honesty.md` bullet drafts filled ONLY with numbers that exist in `results.md`.

**Definition of Done:** a fresh clone runs `make up && make demo-all` successfully; `README.md` renders cleanly; every number in the README appears in `results.md`.
