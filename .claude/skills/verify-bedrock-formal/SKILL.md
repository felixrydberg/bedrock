---
name: verify-bedrock-formal
description: "Formally verify Bedrock's distributed protocols in docs/spec/*.tla using TLC 1.8.0 (scripts/tlc.sh) and explain results with /statechart. Use whenever changing Raft membership/writes, relay replication, cell membership/handoff, volume quorum/cold-tier/DC moves, KV actors, deploy control plane, gateway freshness, alarms, or WebSockets."
---

Read `.agents/skills/verify-bedrock-formal/SKILL.md` in full and follow it. The canonical runner (`.agents/skills/verify-bedrock-formal/scripts/control-formal.py`) and Bedrock TLA+ models (`docs/spec/`, `scripts/tlc.sh`) live in the repository.
