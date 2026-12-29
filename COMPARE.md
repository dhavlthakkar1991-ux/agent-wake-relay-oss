# Prior art, proposed positioning and evidence
Sources checked 27 December 2026. Primary project documentation only; no claim that a feature absent from documentation is absent from a product.

| Project or capability | Documented overlap | Proposed distinction (not yet a proven comparative advantage) |
|---|---|---|
| [Claude Code cloud scheduled tasks / routines](https://code.claude.com/docs/en/overview) | GitHub and API event triggers, cloud execution independent of user's machine, scheduled fallback | Agent Wake Relay composes existing provider capabilities into a common, role-specific GitHub exact-SHA policy and receipt flow. Event triggers themselves are not our invention. |
| [GitHub webhooks](https://docs.github.com/en/webhooks/about-webhooks) | Event delivery instead of API polling | Relay applies project-specific independent review provenance, exact-current-head validation, explicit holds and dedup policy; transport is ordinary prior art. |
| [ai-memory](https://github.com/akitaonrails/ai-memory/blob/main/docs/mcp-install.md) | Shared long-term memory, cross-agent handoffs, startup hooks and context retrieval | This design is intentionally not memory or transcript capture. It references only a bounded current PR handoff and existing reviewer session. These can coexist. |
| [ECX](https://github.com/saksham10arora-dotcom/ecx/tree/ff81041006c2a6a2f639348bf14f87cf8143974d) | Phone vault, local inter-agent mail and sync | The relay does not need automatic session capture, hooks, phone-vault sync or inbox auto-merge. Compare [phone sync](https://github.com/saksham10arora-dotcom/ecx/blob/ff81041006c2a6a2f639348bf14f87cf8143974d/phone-vault/sync.sh) and [privacy policy](https://github.com/saksham10arora-dotcom/ecx/blob/ff81041006c2a6a2f639348bf14f87cf8143974d/PRIVACY.md). |
| [claude-codex-orchestrator (maybeabhinav)](https://github.com/maybeabhinav/claude-codex-orchestrator) | Claude and Codex local orchestration via cmux and resumable CLI turns | Intended to coordinate pre-existing hosted sessions instead of requiring a continuously running local CLI orchestrator. |
| [codex-orchestrator (alexzh3)](https://github.com/alexzh3/codex-orchestrator/) | Claude plugin for supervising Codex workers, monitoring, exact-SHA independent reviews and recorded handoffs | Relay is a narrow external wake/admission policy layer, independent of a particular supervisor/model or local transcript store. |
| [github-orchestrator (vector67)](https://github.com/vector67/github-orchestrator) | PR changes trigger background local Claude or Codex worktree agents | Strong overlap with event-driven PR automation. Our proposed focus is existing independent hosted sessions, explicit owner/hold gates and no agent-generated PR approval or merge. Verify competing capabilities before making negative claims. |
| [chipping-orchestrator](https://github.com/chippingway/chipping-orchestrator) | Autonomous issue-to-reviewed-PR pipeline for multiple CLI agents | Narrow composition over existing independent project sessions rather than creating a new issue-to-PR execution pipeline. |
| [pragmatic-orchestration](https://github.com/CodeAlive-AI/pragmatic-orchestration) | Cross-vendor delegation and review, remote agents, durable continuation | Strong overlap at the orchestration layer. Proposed emphasis: minimal event policy with no new long-running local process and owner controls retained. |

## Evidence-based release language
"Event-driven handoffs for agents that already have a place to work. Reuse provider-owned event triggers and trusted project PRs, pin each handoff to its exact commit, and make explicit review/approval gates the default."

Saying "first", "only", "breakthrough", "guaranteed near-real-time", "no running infrastructure" (hosted adapters still require services), "zero token usage" or "guaranteed cheaper than every competitor" is unsupported. Polling can consume repeated agent turns and tokens. The expected reduction is **idle polling turns avoided**, not measured input/output token savings yet.

A useful next benchmark: a 24-hour synthetic schedule with matched tasks/PR changes under a fixed polling cadence and event-driven mode. Record number of idle model turns, useful turns, actual tokens where reported, delivery latency distribution, duplicate and stale refusals, missed events and recovery. Use the same number of changes and same model/prompt, no additional paid experiments without approval. Report raw results and confidence limits, including fallback and infrastructure costs.

## Security references
- [GitHub validating webhook deliveries](https://docs.github.com/en/webhooks/using-webhooks/validating-webhook-deliveries)
- [GitHub best practices for webhooks](https://docs.github.com/en/webhooks/using-webhooks/best-practices-for-using-webhooks)
