#!/usr/bin/env python3
"""Agent-friendly TLC formal verification runner for Bedrock (docs/spec).

Enforces AGENTS.md guardrails automatically:
  - Maps changed files from git diff to the exact TLA+ models that cover them.
  - Enforces TLC_WORKERS <= 4 and bounded JVM heap (default 4g; never -workers auto).
  - Refuses to start while another heavy job (TLC, cargo, vopr, crash) is running.
  - Never modifies or weakens committed docs/spec/*.cfg or *.tla files.
  - Works from both WSL/Linux and Windows PowerShell (invoking Git Bash + Java).
"""

from __future__ import annotations

import argparse
import json
import os
import platform
import re
import shutil
import subprocess
import sys
import time
from pathlib import Path
from typing import Any


REPO_ROOT = Path(__file__).resolve().parents[4]
SPEC_DIR = REPO_ROOT / "docs" / "spec"
TLC_SH = REPO_ROOT / "scripts" / "tlc.sh"
DEFAULT_EVIDENCE_ROOT = Path.home() / ".cache" / "bedrock-evidence"
MAX_WORKERS = 4
SYNC_COMMIT = "0c964c44c8d7b0241f98c9ff4d10bb07907f9f0b"

# Maps path prefixes in crates/ or docs/spec/ to the TLC models in scripts/tlc.sh that cover them.
COVERAGE_RULES: list[tuple[str, list[str]]] = [
    ("crates/lib/src/deploy.rs", ["deploy"]),
    ("crates/lib/src/cdn.rs", ["deploy", "cdn_gc", "cdn_gc-split", "cdn_idle"]),
    ("crates/api/src/", ["raft_writer", "raft_writer-durable", "raft_members-small", "appointed_writer-small", "materialized"]),
    ("crates/lib/src/replication/writer", ["raft_writer", "raft_writer-durable", "raft_members-small", "appointed_writer-small", "materialized"]),
    ("crates/lib/src/replication/quorum", ["raft_writer", "raft_members-small", "appointed_writer-small"]),
    ("crates/lib/src/storage/slate", ["materialized"]),
    ("crates/lib/src/relays/sources.rs", ["kv_actor-spread", "relays"]),
    ("crates/lib/src/relays/", ["relays", "follows", "merge", "freshness", "cells"]),
    ("crates/relay/src/placement", ["placement", "placement-single", "membership", "handoff"]),
    ("crates/relay/src/", ["relays", "cell", "membership", "publisher", "service_isolation", "handoff"]),
    ("crates/lib/src/membership", ["cell", "membership", "publisher", "service_isolation", "handoff"]),
    ("crates/lib/src/placement", ["membership", "handoff", "placement-single"]),
    ("crates/kv/src/", ["kv_actor-local", "kv_actor-spread", "kv_admission"]),
    ("crates/cdn/src/", ["handoff-cdn", "deploy", "cdn_gc", "cdn_gc-split", "cdn_idle"]),
    ("crates/gateway/src/sockets", ["websockets-local", "websocket_transport"]),
    ("crates/lib/src/websockets", ["websockets-local", "websocket_transport"]),
    ("crates/gateway/src/cells", ["cells"]),
    ("crates/gateway/src/", ["cells", "freshness", "websockets-local"]),
    ("crates/volume/src/", ["volume-base", "volume-handoff", "volume-wipe", "volume-truncate", "volume-delete-handoff", "volume-delete-truncate", "volume-delete-wipe", "volume-close-handoff", "volume-close-wipe", "volume_cold-split", "volume_cold-move"]),
    ("crates/compute/src/alarms", ["alarms"]),
    ("crates/compute/src/sandbox", ["restart"]),
    ("crates/compute/src/", ["volume-base", "alarms", "kv_actor-local", "volume_dc-small"]),
]

# Approximate runtime tiers from docs/spec/README.md and scripts/tlc.sh comments.
HEAVY_MODELS = {
    "appointed_writer",
    "appointed_writer-members",
    "handoff",
    "handoff-ranges",
    "handoff-volume-faulty",
    "handoff-volume-split",
    "membership",
    "volume_dc",
    "kv_actor",
    "websockets",
    "raft_members",
    "volume-close-handoff",
}
MEDIUM_MODELS = {
    "appointed_writer-small",
    "appointed_writer-log",
    "appointed_writer-members-log",
    "volume_dc-small",
    "volume-base",
    "volume-handoff",
    "volume-wipe",
    "volume-rewipe",
    "volume-topology",
    "volume-truncate",
    "volume-delete-handoff",
    "volume-delete-truncate",
    "volume-delete-wipe",
    "volume-close-wipe",
    "kv_actor-local",
    "kv_actor-overwrite",
    "kv_actor-review",
    "kv_actor-spread",
    "websockets-local",
    "cell",
    "service_isolation",
    "raft_writer",
    "raft_writer-durable",
    "raft_members-small",
    "raft_members-two",
    "raft_members-four",
    "placement",
}


def emit(payload: dict[str, Any], code: int = 0) -> None:
    print(json.dumps(payload, indent=2, sort_keys=True))
    sys.exit(code)


def fail(message: str, hint: str | None = None, extra: dict[str, Any] | None = None, code: int = 1) -> None:
    payload: dict[str, Any] = {"ok": False, "error": message}
    if hint:
        payload["hint"] = hint
    if extra:
        payload.update(extra)
    emit(payload, code=code)


def run_capture(cmd: list[str], cwd: Path | None = None, env: dict[str, str] | None = None) -> tuple[int, str, str]:
    try:
        proc = subprocess.run(
            cmd,
            cwd=str(cwd) if cwd else None,
            env=env,
            text=True,
            capture_output=True,
            check=False,
        )
        return proc.returncode, proc.stdout, proc.stderr
    except OSError as e:
        return 126, "", str(e)


def parse_tlc_sh() -> tuple[list[str], dict[str, list[tuple[str, str]]]]:
    text = TLC_SH.read_text(encoding="utf-8")
    m_models = re.search(r'^models="([^"]+)"', text, re.MULTILINE)
    models = m_models.group(1).split() if m_models else []
    m_bugs = re.search(r"^BUGS='\n(.*?)\n'", text, re.MULTILINE | re.DOTALL)
    bugs: dict[str, list[tuple[str, str]]] = {}
    if m_bugs:
        for line in m_bugs.group(1).splitlines():
            parts = line.strip().split()
            if len(parts) == 3:
                bugs.setdefault(parts[0], []).append((parts[1], parts[2]))
                if parts[0] not in models and (SPEC_DIR / f"{parts[0]}.cfg").exists():
                    models.append(parts[0])
    return models, bugs


def detect_heavy_jobs() -> list[dict[str, Any]]:
    if platform.system() != "Linux":
        return []
    rc, out, _ = run_capture(["ps", "-eo", "pid,comm,args"])
    if rc != 0:
        return []
    my_pid, parent_pid = os.getpid(), os.getppid()
    heavy: list[dict[str, Any]] = []
    markers = ("tlc2.TLC", "scripts/tlc.sh", "scripts/vopr.sh", "scripts/crash.sh", "cargo test", "cargo build")
    for line in out.splitlines()[1:]:
        parts = line.strip().split(None, 2)
        if len(parts) < 3:
            continue
        pid = int(parts[0])
        if pid in (my_pid, parent_pid):
            continue
        comm, args = parts[1], parts[2]
        if any(m in args for m in markers) or comm in ("rustc",):
            if "control-formal.py" in args:
                continue
            heavy.append({"pid": pid, "comm": comm, "args": args[:160]})
    return heavy


def resolve_bash_and_env(workers: int, heap: str) -> tuple[list[str], dict[str, str], str]:
    env = os.environ.copy()
    env["TLC_WORKERS"] = str(workers)
    env["TLC_HEAP"] = heap
    env["JDK_JAVA_OPTIONS"] = f"-Xmx{heap}"

    if platform.system() == "Windows":
        git_bash = Path(r"C:\Program Files\Git\bin\bash.exe")
        if not git_bash.exists():
            fail("Git Bash not found at C:\\Program Files\\Git\\bin\\bash.exe.", hint="Install Git for Windows or run inside WSL.")
        if not shutil.which("java"):
            fail("java not found on Windows PATH.", hint="Ensure Java 11+ is installed and on PATH.")
        return [str(git_bash), "scripts/tlc.sh"], env, "windows-git-bash"

    # Linux / WSL: prefer native java; fall back to Windows java.exe via PATH shim if running in WSL.
    if shutil.which("java"):
        return ["bash", "scripts/tlc.sh"], env, "linux-native-java"

    win_java_dirs = [
        "/mnt/c/Program Files/Java/jdk-24/bin",
        "/mnt/c/Program Files/Java/jdk-17/bin",
        "/mnt/c/Program Files/Common Files/Oracle/Java/javapath",
    ]
    for d in win_java_dirs:
        exe = Path(d) / "java.exe"
        if not exe.exists():
            continue
        rc_j, _, _ = run_capture([str(exe), "-version"])
        if rc_j != 0:
            continue
        # scripts/tlc.sh calls `java` directly; create a tiny shim dir in /tmp if needed.
        shim_dir = Path("/tmp/bedrock-java-shim")
        shim_dir.mkdir(parents=True, exist_ok=True)
        shim = shim_dir / "java"
        shim.write_text(f'#!/usr/bin/env bash\nexec "{exe}" "$@"\n', encoding="utf-8")
        shim.chmod(0o755)
        env["PATH"] = f"{shim_dir}:{env.get('PATH', '')}"
        return ["bash", "scripts/tlc.sh"], env, f"wsl-windows-java ({exe})"

    fail(
        "No executable Java 11+ binary found in this environment (WSL Windows-exe interop may be disabled).",
        hint=(
            "On Windows, run from PowerShell using Git Bash + Windows Java: "
            "python .agents/skills/verify-bedrock-formal/scripts/control-formal.py run <model> "
            '(or: & "C:\\Program Files\\Git\\bin\\bash.exe" scripts/tlc.sh <model>). '
            "Inside WSL, install OpenJDK (`sudo apt install default-jre-headless`)."
        ),
    )
    raise AssertionError("unreachable")


def model_tier(name: str) -> str:
    if name in HEAVY_MODELS:
        return "heavy"
    if name in MEDIUM_MODELS:
        return "medium"
    return "fast"


def cmd_list(_args: argparse.Namespace) -> None:
    models, bugs = parse_tlc_sh()
    entries = []
    for m in models:
        spec_base = m.split("-", 1)[0]
        entries.append(
            {
                "model": m,
                "tla": f"docs/spec/{spec_base}.tla",
                "cfg": f"docs/spec/{m}.cfg",
                "bug_controls": len(bugs.get(m, [])),
                "tier": model_tier(m),
            }
        )
    emit({"ok": True, "sync_commit": SYNC_COMMIT, "count": len(entries), "models": entries})


def cmd_affected(args: argparse.Namespace) -> None:
    changed: set[str] = set()
    for git_cmd in (
        ["git", "diff", "--name-only", f"{args.base}...HEAD"],
        ["git", "diff", "--name-only"],
        ["git", "diff", "--cached", "--name-only"],
    ):
        rc, out, _ = run_capture(git_cmd, cwd=REPO_ROOT)
        if rc == 0:
            for line in out.splitlines():
                if line.strip():
                    changed.add(line.strip())

    models: list[str] = []
    matched_files: dict[str, list[str]] = {}
    all_models, _ = parse_tlc_sh()

    for path in sorted(changed):
        hits: list[str] = []
        if path.startswith("docs/spec/") and (path.endswith(".tla") or path.endswith(".cfg")):
            stem = Path(path).stem
            for m in all_models:
                if m == stem or m.startswith(f"{stem}-"):
                    hits.append(m)
        else:
            for prefix, mapped in COVERAGE_RULES:
                if path.startswith(prefix):
                    hits.extend(mapped)
        if hits:
            uniq = sorted(set(hits))
            matched_files[path] = uniq
            for m in uniq:
                if m not in models:
                    models.append(m)

    emit(
        {
            "ok": True,
            "base": args.base,
            "sync_commit": SYNC_COMMIT,
            "changed_files": sorted(changed),
            "matched_files": matched_files,
            "recommended_models": [{"model": m, "tier": model_tier(m)} for m in models],
            "note": "Heavy models may take minutes to hours locally; use smaller companion configs (e.g. volume_dc-small, raft_members-small, kv_actor-local, websockets-local) for quick iteration and state which bounds ran.",
        }
    )


def cmd_run(args: argparse.Namespace) -> None:
    if args.workers < 1 or args.workers > MAX_WORKERS:
        fail(
            f"--workers must be between 1 and {MAX_WORKERS} (AGENTS.md power cap; never use auto).",
            hint="Use --workers 2 (default) or at most --workers 4.",
        )
    all_models, bugs = parse_tlc_sh()
    model = args.model
    cfg_path = SPEC_DIR / f"{model}.cfg"
    tla_base = model.split("-", 1)[0]
    tla_path = SPEC_DIR / f"{tla_base}.tla"
    if not cfg_path.exists() or not tla_path.exists():
        fail(
            f"Unknown model '{model}': expected {tla_path.name} and {cfg_path.name} in docs/spec/.",
            hint="Run 'control-formal.py list' to see registered models.",
        )

    base_cmd, env, java_mode = resolve_bash_and_env(args.workers, args.heap)
    cmd = [*base_cmd, model]
    bounds_text = cfg_path.read_text(encoding="utf-8").strip()

    if args.dry_run:
        emit(
            {
                "ok": True,
                "dry_run": True,
                "model": model,
                "tier": model_tier(model),
                "registered_in_tlc_sh": model in all_models,
                "bug_controls": len(bugs.get(model, [])),
                "java_mode": java_mode,
                "command": cmd,
                "workers": args.workers,
                "heap": args.heap,
                "config": bounds_text,
            }
        )

    if not args.allow_concurrent:
        heavy = detect_heavy_jobs()
        if heavy:
            fail(
                "Another heavy job is currently running; AGENTS.md caps heavy runs to one at a time.",
                extra={"heavy_jobs": heavy},
            )

    started = time.time()
    rc, out, err = run_capture(cmd, cwd=REPO_ROOT, env=env)
    elapsed = round(time.time() - started, 2)
    combined = out + ("\n--- STDERR ---\n" + err if err else "")

    pass_lines = [line for line in out.splitlines() if line.startswith("PASS ")]
    fail_lines = [line for line in out.splitlines() if line.startswith("FAIL ")]

    evidence_dir = Path(args.evidence) if args.evidence else DEFAULT_EVIDENCE_ROOT / f"tlc-{model}-{int(started)}"
    evidence_dir.mkdir(parents=True, exist_ok=True)
    log_path = evidence_dir / f"tlc-{model}.log"
    log_path.write_text(combined, encoding="utf-8")

    raw_tlc_log = REPO_ROOT / "target" / "tlc" / f"{model}.log"
    copied_raw_log = None
    tlc_tail: list[str] = []
    if raw_tlc_log.exists():
        raw_text = raw_tlc_log.read_text(encoding="utf-8", errors="replace")
        copied_raw_log = str(evidence_dir / f"tlc-{model}-raw.log")
        Path(copied_raw_log).write_text(raw_text, encoding="utf-8")
        tlc_tail = raw_text.splitlines()[-30:]

    summary = {
        "ok": rc == 0 and not fail_lines,
        "model": model,
        "tier": model_tier(model),
        "workers": args.workers,
        "heap": args.heap,
        "java_mode": java_mode,
        "exit_code": rc,
        "elapsed_seconds": elapsed,
        "sync_commit": SYNC_COMMIT,
        "config": bounds_text,
        "pass_lines": pass_lines,
        "fail_lines": fail_lines,
        "evidence": {
            "log": str(log_path),
            "raw_tlc_log": copied_raw_log,
            "summary": str(evidence_dir / f"tlc-{model}.json"),
        },
        "next_step": "Use pstack /statechart to explain any counterexample path or visualize the verified state graph.",
    }
    if not summary["ok"] and tlc_tail:
        summary["raw_tlc_tail"] = tlc_tail
    (evidence_dir / f"tlc-{model}.json").write_text(json.dumps(summary, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    emit(summary, code=0 if summary["ok"] else 1)


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(
        prog="control-formal.py",
        description="Run Bedrock's TLA+ formal verification suite (docs/spec + scripts/tlc.sh) with AGENTS.md resource caps.",
    )
    sub = p.add_subparsers(dest="command", required=True)

    ls = sub.add_parser("list", help="List all TLA+ models registered in scripts/tlc.sh with bug counts and runtime tiers.")
    ls.set_defaults(func=cmd_list)

    aff = sub.add_parser("affected", help="Map changed files in git diff to the TLA+ models that cover them.")
    aff.add_argument("--base", default="main", help="Base git ref to diff against (default: main).")
    aff.set_defaults(func=cmd_affected)

    rn = sub.add_parser("run", help="Run one TLA+ model and all its registered deliberate-bug controls via scripts/tlc.sh.")
    rn.add_argument("model", help="Model/config name (e.g. deploy, materialized, relays, raft_members-small, volume-base).")
    rn.add_argument("--workers", type=int, default=2, help="Fixed TLC worker count (1..4, default: 2).")
    rn.add_argument("--heap", default="4g", help="JVM heap bound (default: 4g).")
    rn.add_argument("--evidence", help="Directory to write TLC summary JSON and full output log.")
    rn.add_argument("--dry-run", action="store_true", help="Show resolved command, config bounds, and bug count without running.")
    rn.add_argument("--allow-concurrent", action="store_true", help="Bypass the heavy-job guard.")
    rn.set_defaults(func=cmd_run)

    return p


def main() -> None:
    args = build_parser().parse_args()
    args.func(args)


if __name__ == "__main__":
    main()
