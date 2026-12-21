#!/usr/bin/env python3
"""Agent-friendly verification harness for Bedrock.

Drives Bedrock's real runnable surfaces without clobbering sibling checkouts,
shared target directories, or proof artifacts:
  - doctor: read-only environment, toolchain, heavy-job, and active-stack check
  - sim: focused madsim real-code scenarios under tests/sim
  - vopr: deterministic fault-injection sweeps/replays via scripts/vopr.sh
  - crash: real-binary SIGKILL/disk/network/S3 checks via scripts/crash.sh
  - stack: isolated local single-region binary cluster (api + relay + quicksilver)
  - cleanup: PID-scoped teardown of scratch stacks and optional verify target dirs

Run inside WSL on Windows (`wsl.exe -e bash -lc "python3 .agents/skills/verify-bedrock/scripts/control-bedrock.py ..."`).
"""

from __future__ import annotations

import argparse
import glob
import json
import os
import platform
import secrets
import shutil
import signal
import socket
import subprocess
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path
from typing import Any


REPO_ROOT = Path(__file__).resolve().parents[4]
VERIFY_TMP_PREFIX = "bedrock-verify-"
DEFAULT_EVIDENCE_ROOT = Path.home() / ".cache" / "bedrock-evidence"
MAX_BUILD_JOBS = 4
DEFAULT_WRITE_TOKEN = "verify-bedrock-token"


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


def require_linux(subcommand: str) -> None:
    if platform.system() != "Linux":
        fail(
            f"'{subcommand}' must run in WSL/Linux (Windows lacks libclang for RocksDB bindings and madsim).",
            hint=(
                'Run from PowerShell via: wsl.exe -e bash -lc '
                f'"cd /mnt/c/Users/balle/Documents/GitHub/bedrock && python3 .agents/skills/verify-bedrock/scripts/control-bedrock.py {subcommand} ..."'
            ),
        )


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


def git_info() -> dict[str, str]:
    rc_h, head, _ = run_capture(["git", "rev-parse", "HEAD"], cwd=REPO_ROOT)
    rc_b, branch, _ = run_capture(["git", "rev-parse", "--abbrev-ref", "HEAD"], cwd=REPO_ROOT)
    rc_s, status, _ = run_capture(["git", "status", "--porcelain"], cwd=REPO_ROOT)
    return {
        "head": head.strip() if rc_h == 0 else "unknown",
        "branch": branch.strip() if rc_b == 0 else "unknown",
        "dirty": "yes" if (rc_s == 0 and bool(status.strip())) else "no",
        "checkout": REPO_ROOT.name,
    }


def detect_heavy_jobs() -> list[dict[str, Any]]:
    if platform.system() != "Linux":
        return []
    rc, out, _ = run_capture(["ps", "-eo", "pid,comm,args"])
    if rc != 0:
        return []
    my_pid = os.getpid()
    parent_pid = os.getppid()
    heavy: list[dict[str, Any]] = []
    markers = ("tlc2.TLC", "scripts/tlc.sh", "scripts/vopr.sh", "scripts/crash.sh", "cargo test", "cargo build", "cargo clippy")
    for line in out.splitlines()[1:]:
        parts = line.strip().split(None, 2)
        if len(parts) < 3:
            continue
        pid = int(parts[0])
        if pid in (my_pid, parent_pid):
            continue
        comm, args = parts[1], parts[2]
        if any(m in args for m in markers) or comm in ("rustc",):
            if "control-bedrock.py" in args:
                continue
            heavy.append({"pid": pid, "comm": comm, "args": args[:160]})
    return heavy


def check_heavy_guard(allow_concurrent: bool) -> None:
    if allow_concurrent:
        return
    running = detect_heavy_jobs()
    if running:
        fail(
            "Another heavy job is currently running; AGENTS.md caps heavy runs to one at a time.",
            hint="Wait for the active job to finish, or pass --allow-concurrent only if the listed process is unrelated.",
            extra={"heavy_jobs": running},
        )


def check_http_reachable(url: str, timeout: float = 1.5) -> tuple[bool, int | None, str]:
    try:
        req = urllib.request.Request(url, method="GET")
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return True, resp.status, resp.read(200).decode("utf-8", errors="replace")
    except urllib.error.HTTPError as e:
        return True, e.code, e.read(200).decode("utf-8", errors="replace")
    except Exception as e:
        return False, None, str(e)


def find_java() -> dict[str, Any]:
    candidates = [shutil.which("java")]
    if platform.system() == "Linux":
        candidates.extend(
            [
                "/mnt/c/Program Files/Java/jdk-24/bin/java.exe",
                "/mnt/c/Program Files/Java/jdk-17/bin/java.exe",
                "/mnt/c/Program Files/Common Files/Oracle/Java/javapath/java.exe",
            ]
        )
    for c in candidates:
        if c and Path(c).exists():
            rc, out, err = run_capture([c, "-version"])
            if rc != 0:
                continue
            first_line = (err or out).splitlines()[0] if (err or out) else ""
            return {"found": True, "path": c, "version": first_line}
    return {"found": False, "path": None, "version": None}


def list_active_stacks() -> list[dict[str, Any]]:
    stacks: list[dict[str, Any]] = []
    if platform.system() != "Linux":
        return stacks
    for state_path in sorted(glob.glob(f"/tmp/{VERIFY_TMP_PREFIX}*/state.json")):
        try:
            data = json.loads(Path(state_path).read_text(encoding="utf-8"))
        except Exception:
            continue
        alive: dict[str, bool] = {}
        for name, info in data.get("nodes", {}).items():
            pid = info.get("pid")
            try:
                os.kill(pid, 0)
                alive[name] = True
            except Exception:
                alive[name] = False
        stacks.append(
            {
                "run_id": data.get("run_id"),
                "dir": data.get("dir"),
                "git_head": data.get("git_head"),
                "alive": alive,
            }
        )
    return stacks


def verify_target_dir(madsim: bool) -> Path:
    suffix = "-madsim" if madsim else ""
    return Path.home() / f"bedrock-verify-{REPO_ROOT.name}{suffix}"


def write_evidence(evidence_dir: Path, name: str, summary: dict[str, Any], log_text: str | None = None) -> dict[str, str]:
    evidence_dir.mkdir(parents=True, exist_ok=True)
    summary_path = evidence_dir / f"{name}.json"
    summary_path.write_text(json.dumps(summary, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    paths = {"summary": str(summary_path)}
    if log_text is not None:
        log_path = evidence_dir / f"{name}.log"
        log_path.write_text(log_text, encoding="utf-8")
        paths["log"] = str(log_path)
    return paths


def cmd_doctor(args: argparse.Namespace) -> None:
    docker_ok = False
    docker_ver = None
    if shutil.which("docker"):
        rc, out, _ = run_capture(["docker", "info", "--format", "{{.ServerVersion}}"])
        if rc == 0 and out.strip():
            docker_ok = True
            docker_ver = out.strip()
    s3_ok, s3_status, _ = check_http_reachable(args.s3_endpoint)
    cargo_path = shutil.which("cargo")
    cargo_ver = None
    if cargo_path:
        _, out, _ = run_capture([cargo_path, "--version"])
        cargo_ver = out.strip()
    sccache_path = shutil.which("sccache")
    verify_targets = sorted(str(p) for p in Path.home().glob("bedrock-verify-*"))
    payload = {
        "ok": True,
        "git": git_info(),
        "os": platform.system(),
        "repo_root": str(REPO_ROOT),
        "toolchain": {
            "cargo": cargo_ver,
            "sccache": sccache_path,
            "rustc_wrapper": os.environ.get("RUSTC_WRAPPER"),
            "java": find_java(),
            "tla2tools_jar": (REPO_ROOT / "scripts" / "tla2tools.jar").exists(),
            "workerd": os.environ.get("BEDROCK_WORKERD") or shutil.which("workerd"),
        },
        "docker": {"running": docker_ok, "version": docker_ver},
        "s3": {"endpoint": args.s3_endpoint, "reachable": s3_ok, "status": s3_status},
        "heavy_jobs": detect_heavy_jobs(),
        "active_stacks": list_active_stacks(),
        "verify_target_dirs": verify_targets,
    }
    emit(payload, code=0)


def list_sim_tests() -> list[str]:
    sim_dir = REPO_ROOT / "tests" / "sim" / "tests"
    return sorted(p.stem for p in sim_dir.glob("*.rs"))


def cmd_sim(args: argparse.Namespace) -> None:
    tests = list_sim_tests()
    if args.list:
        emit({"ok": True, "count": len(tests), "tests": tests})
    require_linux("sim")
    if not args.test:
        fail("Pass --test <name> or --list.", hint=f"Available tests include: {', '.join(tests[:10])} ...")
    if args.test not in tests:
        fail(
            f"Unknown tests/sim integration target '{args.test}'.",
            hint="Run 'control-bedrock.py sim --list' to see valid targets.",
        )
    target_dir = verify_target_dir(madsim=True)
    cmd = [
        "cargo",
        "test",
        "-j",
        str(MAX_BUILD_JOBS),
        "-p",
        "bedrock-sim",
        "--test",
        args.test,
    ]
    if args.filter:
        cmd.append(args.filter)
    cmd.extend(["--", "--nocapture"])

    env = os.environ.copy()
    env["RUSTFLAGS"] = "--cfg madsim"
    env["RUSTDOCFLAGS"] = "--cfg madsim"
    env["CARGO_TARGET_DIR"] = str(target_dir)
    env["CARGO_BUILD_JOBS"] = str(MAX_BUILD_JOBS)

    if args.dry_run:
        emit(
            {
                "ok": True,
                "dry_run": True,
                "command": cmd,
                "env": {
                    "RUSTFLAGS": env["RUSTFLAGS"],
                    "CARGO_TARGET_DIR": env["CARGO_TARGET_DIR"],
                    "CARGO_BUILD_JOBS": env["CARGO_BUILD_JOBS"],
                },
            }
        )

    check_heavy_guard(args.allow_concurrent)
    started = time.time()
    rc, out, err = run_capture(cmd, cwd=REPO_ROOT, env=env)
    elapsed = round(time.time() - started, 2)
    combined = out + ("\n--- STDERR ---\n" + err if err else "")

    evidence_dir = Path(args.evidence) if args.evidence else DEFAULT_EVIDENCE_ROOT / f"sim-{args.test}-{int(started)}"
    summary = {
        "ok": rc == 0,
        "kind": "sim",
        "test": args.test,
        "filter": args.filter,
        "exit_code": rc,
        "elapsed_seconds": elapsed,
        "git": git_info(),
        "command": cmd,
        "cargo_target_dir": str(target_dir),
    }
    artifacts = write_evidence(evidence_dir, f"sim-{args.test}", summary, combined)
    summary["evidence"] = artifacts
    summary["stdout_tail"] = out.splitlines()[-25:]
    if rc != 0:
        summary["stderr_tail"] = err.splitlines()[-25:]
    emit(summary, code=0 if rc == 0 else rc)


def cmd_vopr(args: argparse.Namespace) -> None:
    require_linux("vopr")
    cmd = ["bash", "scripts/vopr.sh", args.mode, *args.extra]
    target_dir = verify_target_dir(madsim=True)
    env = os.environ.copy()
    env["CARGO_TARGET_DIR"] = str(target_dir)
    env["CARGO_BUILD_JOBS"] = str(MAX_BUILD_JOBS)
    env["VOPR_JOBS"] = str(MAX_BUILD_JOBS)
    if args.faults:
        env["BEDROCK_VOPR_FAULTS"] = args.faults
    if args.seconds is not None:
        env["BEDROCK_VOPR_SECONDS"] = str(args.seconds)

    if args.dry_run:
        emit({"ok": True, "dry_run": True, "command": cmd, "cargo_target_dir": str(target_dir)})

    check_heavy_guard(args.allow_concurrent)
    started = time.time()
    rc, out, err = run_capture(cmd, cwd=REPO_ROOT, env=env)
    elapsed = round(time.time() - started, 2)
    combined = out + ("\n--- STDERR ---\n" + err if err else "")
    evidence_dir = Path(args.evidence) if args.evidence else DEFAULT_EVIDENCE_ROOT / f"vopr-{args.mode}-{int(started)}"
    summary = {
        "ok": rc == 0,
        "kind": "vopr",
        "mode": args.mode,
        "exit_code": rc,
        "elapsed_seconds": elapsed,
        "git": git_info(),
        "command": cmd,
        "cargo_target_dir": str(target_dir),
    }
    artifacts = write_evidence(evidence_dir, f"vopr-{args.mode}", summary, combined)
    summary["evidence"] = artifacts
    summary["stdout_tail"] = out.splitlines()[-25:]
    if rc != 0:
        summary["stderr_tail"] = err.splitlines()[-25:]
    emit(summary, code=0 if rc == 0 else rc)


def cmd_crash(args: argparse.Namespace) -> None:
    require_linux("crash")
    cmd = ["bash", "scripts/crash.sh", args.scenario]
    target_dir = verify_target_dir(madsim=False)
    env = os.environ.copy()
    env["CARGO_TARGET_DIR"] = str(target_dir)
    env["CARGO_BUILD_JOBS"] = str(MAX_BUILD_JOBS)
    if args.seed is not None:
        env["BEDROCK_CRASH_SEED"] = str(args.seed)
    if args.seconds is not None:
        env["BEDROCK_CRASH_SECONDS"] = str(args.seconds)
    if args.faults:
        env["BEDROCK_CRASH_FAULTS"] = args.faults

    if args.dry_run:
        emit({"ok": True, "dry_run": True, "command": cmd, "cargo_target_dir": str(target_dir)})

    rc_d, out_d, _ = run_capture(["docker", "info", "--format", "{{.ServerVersion}}"])
    if rc_d != 0 or not out_d.strip():
        fail(
            "Docker daemon is not reachable; scripts/crash.sh requires Docker for SeaweedFS (bedrock-crash-s3 on :8333).",
            hint="Start Docker Desktop (with WSL integration enabled) and re-run 'control-bedrock.py doctor'.",
        )

    check_heavy_guard(args.allow_concurrent)
    started = time.time()
    rc, out, err = run_capture(cmd, cwd=REPO_ROOT, env=env)
    elapsed = round(time.time() - started, 2)
    combined = out + ("\n--- STDERR ---\n" + err if err else "")
    evidence_dir = Path(args.evidence) if args.evidence else DEFAULT_EVIDENCE_ROOT / f"crash-{args.scenario}-{int(started)}"
    summary = {
        "ok": rc == 0,
        "kind": "crash",
        "scenario": args.scenario,
        "exit_code": rc,
        "elapsed_seconds": elapsed,
        "git": git_info(),
        "command": cmd,
        "cargo_target_dir": str(target_dir),
    }
    artifacts = write_evidence(evidence_dir, f"crash-{args.scenario}", summary, combined)
    summary["evidence"] = artifacts
    summary["stdout_tail"] = out.splitlines()[-25:]
    if rc != 0:
        summary["stderr_tail"] = err.splitlines()[-25:]
    emit(summary, code=0 if rc == 0 else rc)


def free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


def load_stack_state(run_id: str) -> dict[str, Any]:
    state_path = Path(f"/tmp/{VERIFY_TMP_PREFIX}{run_id}/state.json")
    if not state_path.exists():
        fail(
            f"No verification stack state found for run_id '{run_id}'.",
            hint="Run 'control-bedrock.py doctor' to list active stacks, or launch one with 'stack launch'.",
        )
    return json.loads(state_path.read_text(encoding="utf-8"))


def wait_ready(url: str, proc: subprocess.Popen[Any], timeout: float = 30.0) -> bool:
    deadline = time.time() + timeout
    while time.time() < deadline:
        if proc.poll() is not None:
            return False
        ok, status, _ = check_http_reachable(url, timeout=1.0)
        if ok and status == 200:
            return True
        time.sleep(0.25)
    return False


def stop_stack_state(state: dict[str, Any], dry_run: bool = False) -> dict[str, Any]:
    stopped: dict[str, str] = {}
    for name, info in state.get("nodes", {}).items():
        pid = info.get("pid")
        if dry_run:
            stopped[name] = f"would-kill pid {pid}"
            continue
        try:
            os.kill(pid, signal.SIGTERM)
            deadline = time.time() + 5.0
            while time.time() < deadline:
                try:
                    os.kill(pid, 0)
                    time.sleep(0.1)
                except ProcessLookupError:
                    break
            else:
                os.kill(pid, signal.SIGKILL)
            stopped[name] = f"stopped pid {pid}"
        except ProcessLookupError:
            stopped[name] = f"already-exited pid {pid}"
        except Exception as e:
            stopped[name] = f"error pid {pid}: {e}"
    stack_dir = Path(state["dir"])
    if not dry_run and stack_dir.exists() and str(stack_dir).startswith(f"/tmp/{VERIFY_TMP_PREFIX}"):
        shutil.rmtree(stack_dir, ignore_errors=True)
    return {"run_id": state.get("run_id"), "stopped": stopped, "removed_dir": str(stack_dir)}


def cmd_stack_launch(args: argparse.Namespace) -> None:
    require_linux("stack launch")
    run_id = args.run_id or secrets.token_hex(4)
    stack_dir = Path(f"/tmp/{VERIFY_TMP_PREFIX}{run_id}")
    if stack_dir.exists():
        fail(
            f"Stack directory {stack_dir} already exists.",
            hint=f"Choose a fresh --run-id or tear down the previous run with 'stack stop --run-id {run_id}'.",
        )
    s3_ok, _, s3_err = check_http_reachable(args.s3_endpoint)
    if not s3_ok:
        fail(
            f"S3 endpoint {args.s3_endpoint} is unreachable ({s3_err}). bedrock-api requires S3 with conditional PUT for SlateDB.",
            hint="Start SeaweedFS (e.g. 'docker run -d --name bedrock-crash-s3 -p 8333:8333 chrislusf/seaweedfs:4.01 server -s3 -dir=/data') or pass --s3-endpoint.",
        )

    target_dir = verify_target_dir(madsim=False)
    build_cmd = [
        "cargo",
        "build",
        "-j",
        str(MAX_BUILD_JOBS),
        "--release",
        "-p",
        "bedrock-api",
        "-p",
        "bedrock-relay",
        "-p",
        "bedrock-quicksilver",
    ]
    if args.dry_run:
        emit(
            {
                "ok": True,
                "dry_run": True,
                "run_id": run_id,
                "stack_dir": str(stack_dir),
                "s3_endpoint": args.s3_endpoint,
                "build_cmd": build_cmd,
                "cargo_target_dir": str(target_dir),
            }
        )

    check_heavy_guard(args.allow_concurrent)
    env = os.environ.copy()
    env["CARGO_TARGET_DIR"] = str(target_dir)
    env["CARGO_BUILD_JOBS"] = str(MAX_BUILD_JOBS)
    rc, _, err = run_capture(build_cmd, cwd=REPO_ROOT, env=env)
    if rc != 0:
        fail("Failed to build bedrock binaries.", extra={"stderr_tail": err.splitlines()[-30:]})

    bins = target_dir / "release"
    ports = {
        "api_listen": free_port(),
        "api_admin": free_port(),
        "api_write": free_port(),
        "relay_listen": free_port(),
        "relay_admin": free_port(),
        "qs_listen": free_port(),
        "qs_admin": free_port(),
    }
    stack_dir.mkdir(parents=True, exist_ok=True)
    for sub in ("api", "relay", "quicksilver", "logs"):
        (stack_dir / sub).mkdir(exist_ok=True)

    bucket = f"{args.bucket}-{run_id}"
    write_token = args.write_token or DEFAULT_WRITE_TOKEN

    specs = [
        (
            "api",
            bins / "bedrock-api",
            {
                "BEDROCK_NODE_ID": f"api-{run_id}",
                "BEDROCK_DATA_DIR": str(stack_dir / "api"),
                "BEDROCK_LISTEN": f"127.0.0.1:{ports['api_listen']}",
                "BEDROCK_ADMIN_LISTEN": f"127.0.0.1:{ports['api_admin']}",
                "BEDROCK_WRITE_LISTEN": f"127.0.0.1:{ports['api_write']}",
                "BEDROCK_WRITE_TOKEN": write_token,
                "BEDROCK_LOCATION__REGION": "eu",
                "BEDROCK_LOCATION__DC": "verify1",
                "BEDROCK_LOCATION__CELL": "eu-1a",
                "BEDROCK_S3__ENDPOINT": args.s3_endpoint,
                "BEDROCK_S3__BUCKET": bucket,
                "BEDROCK_S3__ACCESS_KEY_ID": "local",
                "BEDROCK_S3__SECRET_ACCESS_KEY": "local",
            },
            f"http://127.0.0.1:{ports['api_admin']}/ready",
        ),
        (
            "relay",
            bins / "bedrock-relay",
            {
                "BEDROCK_NODE_ID": f"relay-{run_id}",
                "BEDROCK_DATA_DIR": str(stack_dir / "relay"),
                "BEDROCK_LISTEN": f"127.0.0.1:{ports['relay_listen']}",
                "BEDROCK_ADMIN_LISTEN": f"127.0.0.1:{ports['relay_admin']}",
                "BEDROCK_LOCATION__REGION": "eu",
                "BEDROCK_LOCATION__DC": "verify1",
                "BEDROCK_LOCATION__CELL": "eu-1a",
                "BEDROCK_TIER": "region",
                "BEDROCK_UPSTREAMS": f"[127.0.0.1:{ports['api_listen']}]",
            },
            f"http://127.0.0.1:{ports['relay_admin']}/ready",
        ),
        (
            "quicksilver",
            bins / "bedrock-quicksilver",
            {
                "BEDROCK_NODE_ID": f"quicksilver-{run_id}",
                "BEDROCK_DATA_DIR": str(stack_dir / "quicksilver"),
                "BEDROCK_LISTEN": f"127.0.0.1:{ports['qs_listen']}",
                "BEDROCK_ADMIN_LISTEN": f"127.0.0.1:{ports['qs_admin']}",
                "BEDROCK_LOCATION__REGION": "eu",
                "BEDROCK_LOCATION__DC": "verify1",
                "BEDROCK_LOCATION__CELL": "eu-1a",
                "BEDROCK_ROLES": "[l1, l2]",
                "BEDROCK_DATASETS": "[quicksilver]",
                "BEDROCK_RELAYS": f"[127.0.0.1:{ports['relay_listen']}]",
                "BEDROCK_API": f"127.0.0.1:{ports['api_write']}",
            },
            f"http://127.0.0.1:{ports['qs_admin']}/ready",
        ),
    ]

    state: dict[str, Any] = {
        "run_id": run_id,
        "dir": str(stack_dir),
        "git_head": git_info()["head"],
        "s3_endpoint": args.s3_endpoint,
        "bucket": bucket,
        "write_token": write_token,
        "ports": ports,
        "nodes": {},
    }

    for name, binary, node_env, ready_url in specs:
        log_file = open(stack_dir / "logs" / f"{name}.log", "w", encoding="utf-8")
        proc_env = os.environ.copy()
        proc_env.update(node_env)
        proc = subprocess.Popen(
            [str(binary)],
            cwd=str(REPO_ROOT),
            env=proc_env,
            stdout=log_file,
            stderr=subprocess.STDOUT,
            start_new_session=True,
        )
        state["nodes"][name] = {
            "pid": proc.pid,
            "binary": str(binary),
            "ready_url": ready_url,
            "log": str(stack_dir / "logs" / f"{name}.log"),
        }
        if not wait_ready(ready_url, proc, timeout=30.0):
            stop_stack_state(state)
            fail(
                f"Node '{name}' failed to become ready at {ready_url} within 30s (cleaned up all started processes).",
                hint="Inspect SeaweedFS S3 reachability or run with a fresh --run-id.",
            )

    (stack_dir / "state.json").write_text(json.dumps(state, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    emit({"ok": True, "state": state})


def http_call(
    method: str,
    url: str,
    headers: dict[str, str] | None = None,
    body: bytes | None = None,
) -> tuple[int, dict[str, str], str]:
    req = urllib.request.Request(url, data=body, headers=headers or {}, method=method)
    try:
        with urllib.request.urlopen(req, timeout=10.0) as resp:
            return resp.status, dict(resp.headers.items()), resp.read().decode("utf-8", errors="replace")
    except urllib.error.HTTPError as e:
        return e.code, dict(e.headers.items()), e.read().decode("utf-8", errors="replace")


def cmd_stack_status(args: argparse.Namespace) -> None:
    state = load_stack_state(args.run_id)
    probes: dict[str, Any] = {}
    for name, info in state["nodes"].items():
        ok, status, body = check_http_reachable(info["ready_url"])
        probes[name] = {"pid": info["pid"], "ready_reachable": ok, "ready_status": status, "body": body}
    emit({"ok": True, "run_id": args.run_id, "git_head": state.get("git_head"), "probes": probes})


def cmd_stack_mutate(args: argparse.Namespace, method: str) -> None:
    state = load_stack_state(args.run_id)
    port = state["ports"]["api_write"]
    url = f"http://127.0.0.1:{port}/v1/{args.dataset}/{args.namespace}/{args.key}"
    headers = {"Authorization": f"Bearer {state['write_token']}"}
    if args.idempotency_key:
        headers["Idempotency-Key"] = args.idempotency_key
    if args.if_match is not None:
        headers["If-Match"] = str(args.if_match)
    if args.dry_run:
        emit({"ok": True, "dry_run": True, "method": method, "url": url, "headers": list(headers.keys())})
    body = args.value.encode("utf-8") if (method == "PUT" and args.value is not None) else None
    status, resp_headers, resp_body = http_call(method, url, headers=headers, body=body)
    result = {
        "ok": 200 <= status < 300,
        "method": method,
        "url": url,
        "status": status,
        "body": resp_body,
        "headers": resp_headers,
    }
    if args.evidence:
        result["evidence"] = write_evidence(Path(args.evidence), f"stack-{method.lower()}-{args.dataset}-{args.namespace}", result)
    emit(result, code=0 if result["ok"] else 1)


def cmd_stack_admin(args: argparse.Namespace) -> None:
    state = load_stack_state(args.run_id)
    port_map = {"api": "api_admin", "relay": "relay_admin", "quicksilver": "qs_admin"}
    port = state["ports"][port_map[args.node]]
    path = args.path if args.path.startswith("/") else f"/{args.path}"
    url = f"http://127.0.0.1:{port}{path}"
    status, _, body = http_call("GET", url)
    parsed: Any = body
    try:
        parsed = json.loads(body)
    except Exception:
        pass
    result = {"ok": status == 200, "node": args.node, "url": url, "status": status, "body": parsed}
    if args.evidence:
        safe = path.strip("/").replace("/", "-") or "root"
        result["evidence"] = write_evidence(Path(args.evidence), f"admin-{args.node}-{safe}", result)
    emit(result, code=0 if status == 200 else 1)


def cmd_stack_stop(args: argparse.Namespace) -> None:
    state = load_stack_state(args.run_id)
    res = stop_stack_state(state, dry_run=args.dry_run)
    emit({"ok": True, "dry_run": args.dry_run, **res})


def cmd_cleanup(args: argparse.Namespace) -> None:
    require_linux("cleanup")
    removed_stacks: list[dict[str, Any]] = []
    if args.run_id:
        state = load_stack_state(args.run_id)
        removed_stacks.append(stop_stack_state(state, dry_run=args.dry_run))
    elif args.all_stacks:
        for state_path in sorted(glob.glob(f"/tmp/{VERIFY_TMP_PREFIX}*/state.json")):
            state = json.loads(Path(state_path).read_text(encoding="utf-8"))
            removed_stacks.append(stop_stack_state(state, dry_run=args.dry_run))

    removed_targets: list[str] = []
    if args.target_dirs:
        for p in sorted(Path.home().glob(f"bedrock-verify-{REPO_ROOT.name}*")):
            if not args.dry_run:
                shutil.rmtree(p, ignore_errors=True)
            removed_targets.append(str(p))

    emit(
        {
            "ok": True,
            "dry_run": args.dry_run,
            "stacks": removed_stacks,
            "target_dirs": removed_targets,
            "note": "Proof artifacts under ~/.cache/bedrock-evidence/ and custom --evidence paths are never removed by cleanup.",
        }
    )


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(
        prog="control-bedrock.py",
        description="Agent-friendly CLI to verify Bedrock across madsim simulations, VOPR, crash harnesses, and isolated binary stacks.",
    )
    sub = p.add_subparsers(dest="command", required=True)

    doc = sub.add_parser("doctor", help="Read-only environment, toolchain, heavy-job, and active-stack check.")
    doc.add_argument("--s3-endpoint", default="http://127.0.0.1:8333", help="S3/SeaweedFS endpoint to probe.")
    doc.set_defaults(func=cmd_doctor)

    sim = sub.add_parser("sim", help="Run a focused madsim real-code integration scenario in tests/sim.")
    sim.add_argument("--list", action="store_true", help="List available tests/sim integration targets.")
    sim.add_argument("--test", help="Integration test name from tests/sim/tests/<name>.rs.")
    sim.add_argument("--filter", help="Optional test name substring filter.")
    sim.add_argument("--evidence", help="Directory where proof summary and log are saved (survives cleanup).")
    sim.add_argument("--dry-run", action="store_true", help="Print the cargo command and environment without running.")
    sim.add_argument("--allow-concurrent", action="store_true", help="Bypass the heavy-job guard.")
    sim.set_defaults(func=cmd_sim)

    vopr = sub.add_parser("vopr", help="Run deterministic VOPR simulation via scripts/vopr.sh.")
    vopr.add_argument("mode", choices=["quick", "sweep", "soak", "replay"], help="vopr.sh subcommand.")
    vopr.add_argument("extra", nargs="*", help="Positional arguments forwarded to scripts/vopr.sh.")
    vopr.add_argument("--faults", help="BEDROCK_VOPR_FAULTS filter (e.g. storage,rpc).")
    vopr.add_argument("--seconds", type=int, help="BEDROCK_VOPR_SECONDS simulated duration.")
    vopr.add_argument("--evidence", help="Directory for proof artifacts.")
    vopr.add_argument("--dry-run", action="store_true", help="Show command without running.")
    vopr.add_argument("--allow-concurrent", action="store_true", help="Bypass the heavy-job guard.")
    vopr.set_defaults(func=cmd_vopr)

    crash = sub.add_parser("crash", help="Run real-binary crash/fault scenarios via scripts/crash.sh (needs Docker).")
    crash.add_argument("scenario", choices=["run", "volume", "operations", "cdn", "kv", "deploy"], help="crash.sh scenario.")
    crash.add_argument("--seed", type=int, help="BEDROCK_CRASH_SEED.")
    crash.add_argument("--seconds", type=int, help="BEDROCK_CRASH_SECONDS.")
    crash.add_argument("--faults", help="BEDROCK_CRASH_FAULTS (e.g. none).")
    crash.add_argument("--evidence", help="Directory for proof artifacts.")
    crash.add_argument("--dry-run", action="store_true", help="Show command without running.")
    crash.add_argument("--allow-concurrent", action="store_true", help="Bypass the heavy-job guard.")
    crash.set_defaults(func=cmd_crash)

    stack = sub.add_parser("stack", help="Launch, probe, drive, and stop an isolated local binary stack (needs S3).")
    ssub = stack.add_subparsers(dest="stack_cmd", required=True)

    sl = ssub.add_parser("launch", help="Build and start isolated api + relay + quicksilver on ephemeral ports.")
    sl.add_argument("--run-id", help="Unique run identifier (default: random hex).")
    sl.add_argument("--s3-endpoint", default="http://127.0.0.1:8333", help="Reachable S3/SeaweedFS endpoint.")
    sl.add_argument("--bucket", default="bedrock-verify", help="Bucket prefix (run_id is appended).")
    sl.add_argument("--write-token", help="Bearer token for bedrock-api write listener.")
    sl.add_argument("--dry-run", action="store_true", help="Show build and launch plan without running.")
    sl.add_argument("--allow-concurrent", action="store_true", help="Bypass the heavy-job guard.")
    sl.set_defaults(func=cmd_stack_launch)

    st = ssub.add_parser("status", help="Probe /ready on every node in a managed stack.")
    st.add_argument("--run-id", required=True)
    st.set_defaults(func=cmd_stack_status)

    sw = ssub.add_parser("write", help="Send an authenticated PUT /v1/{dataset}/{namespace}/{key} to bedrock-api.")
    sw.add_argument("--run-id", required=True)
    sw.add_argument("--dataset", required=True)
    sw.add_argument("--namespace", required=True)
    sw.add_argument("--key", required=True)
    sw.add_argument("--value", required=True)
    sw.add_argument("--idempotency-key")
    sw.add_argument("--if-match", type=int)
    sw.add_argument("--evidence")
    sw.add_argument("--dry-run", action="store_true")
    sw.set_defaults(func=lambda a: cmd_stack_mutate(a, "PUT"))

    sd = ssub.add_parser("delete", help="Send an authenticated DELETE /v1/{dataset}/{namespace}/{key} to bedrock-api.")
    sd.add_argument("--run-id", required=True)
    sd.add_argument("--dataset", required=True)
    sd.add_argument("--namespace", required=True)
    sd.add_argument("--key", required=True)
    sd.add_argument("--idempotency-key")
    sd.add_argument("--if-match", type=int)
    sd.add_argument("--evidence")
    sd.add_argument("--dry-run", action="store_true")
    sd.set_defaults(func=lambda a: cmd_stack_mutate(a, "DELETE"))

    sa = ssub.add_parser("admin", help="Query /health, /ready, or /metrics on a managed node.")
    sa.add_argument("--run-id", required=True)
    sa.add_argument("--node", choices=["api", "relay", "quicksilver"], required=True)
    sa.add_argument("--path", required=True, help="e.g. /health, /ready, or /metrics")
    sa.add_argument("--evidence")
    sa.set_defaults(func=cmd_stack_admin)

    sp = ssub.add_parser("stop", help="Stop only the PIDs started for --run-id and remove its scratch dir.")
    sp.add_argument("--run-id", required=True)
    sp.add_argument("--dry-run", action="store_true")
    sp.set_defaults(func=cmd_stack_stop)

    cl = sub.add_parser("cleanup", help="Tear down managed verification stacks and optionally remove verify target dirs.")
    cl.add_argument("--run-id", help="Tear down one stack by run_id.")
    cl.add_argument("--all-stacks", action="store_true", help="Tear down all /tmp/bedrock-verify-* stacks.")
    cl.add_argument("--target-dirs", action="store_true", help="Remove ~/bedrock-verify-<checkout>* Cargo target dirs (keeps ~/.cache/sccache).")
    cl.add_argument("--dry-run", action="store_true", help="Report what would be removed without deleting.")
    cl.set_defaults(func=cmd_cleanup)

    return p


def main() -> None:
    parser = build_parser()
    args = parser.parse_args()
    args.func(args)


if __name__ == "__main__":
    main()
