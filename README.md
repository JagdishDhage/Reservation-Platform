# Reservation Platform: AI Build Kit

Goal: AI writes the code. You understand **how it works and why**, and can defend every decision in an interview.

## How to use (3 steps)

1. Create an empty repo `reservation-platform`. Copy this whole kit into it. `CLAUDE.md` stays at the repo root.
2. Open Claude Code in the repo. Run `prompts/phase-0...` first, then 1, 2, 3 in order. **One phase per session** (`/clear` between phases).
3. After EVERY phase, do this loop. It is not optional:
   - Run the demo (`make demo-<name>`) yourself and read the output.
   - Read `docs/phase-N-notes.md` (Claude writes it).
   - Answer that phase's questions in `docs/04-explain-back.md` out loud, without looking.
   - If you can't answer, ask Claude: "Explain X like I'm explaining it to an interviewer, with a diagram."
   - Commit: `phase N: <what>`. Tag `phase-N`.

## Reading order for you (about 60 minutes total)

| File | Why you read it |
|---|---|
| `docs/01-architecture.md` | The picture in your head: services, events, data ownership |
| `docs/02-why.md` | The reasoning behind every decision (the interview material) |
| `docs/03-failure-modes.md` | The 10 problems the project proves. This IS the project. |
| `docs/04-explain-back.md` | Questions you must answer unaided, per phase |
| `docs/05-resume-and-honesty.md` | What you may and may not claim |

## Minimum shippable (if time runs out)

Phases **0, 1, 2, 3, 8** = outbox + idempotency + saga + last-slot race + k6 report. That already beats 95% of "microservices projects". Phases 4 to 7 add depth. Never leave a phase half-done; stop at a phase boundary and write it up.

## Blunt warnings

- "AI wrote it all" is fine. "I can't explain it" is fatal. Interviewers ask "what happens if the process dies right here?" That question is the whole project.
- Do the **naive version first** in each failure mode and watch it break. A fix you never saw fail is a fix you can't explain.
- Do not add services, Kubernetes extras or a UI. Depth beats breadth.
- Do not claim anything on your resume that you did not run. See `docs/05-resume-and-honesty.md`.
