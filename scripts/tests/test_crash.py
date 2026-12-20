"""Linux regressions for scripts/crash.sh temp-dir cleanup."""
import os
from pathlib import Path
import shutil
import subprocess
import tempfile
import unittest


SCRIPTS = Path(__file__).resolve().parents[1]


@unittest.skipUnless(os.name == "posix", "requires Bash and Linux command utilities")
class CrashCleanupTests(unittest.TestCase):
    def run_crash(self, root, args, fixtures=None, extra_env=None):
        commands = root / "bin"
        commands.mkdir(exist_ok=True)
        tmpdir = root / "tmp"
        tmpdir.mkdir(exist_ok=True)
        base_fixtures = {
            "cargo": '#!/bin/bash\necho "Executable crash ($TEST_BIN)"\n',
            "docker": '#!/bin/bash\necho true\n',
            "curl": '#!/bin/bash\nexit 0\n',
            "crash": (
                '#!/bin/bash\n'
                'dir="${BEDROCK_CRASH_DIR:-${TMPDIR:-/tmp}/bedrock-crash-$BEDROCK_CRASH_SEED}"\n'
                'mkdir -p "$dir"\n'
                'echo "faults" > "$dir/faults.log"\n'
                'if [ "$BEDROCK_CRASH_SEED" = "${FAIL_SEED:-}" ]; then\n'
                '  echo "seed $BEDROCK_CRASH_SEED broke invariant"\n'
                '  exit 1\n'
                'fi\n'
                'echo "CRASH seed=$BEDROCK_CRASH_SEED ok"\n'
            ),
        }
        if fixtures:
            base_fixtures.update(fixtures)
        for name, contents in base_fixtures.items():
            path = commands / name
            path.write_text(contents)
            path.chmod(0o755)
        env = dict(
            os.environ,
            PATH=f"{commands}:{os.environ['PATH']}",
            TEST_BIN=str(commands / "crash"),
            TMPDIR=str(tmpdir),
        )
        env.pop("KEEP_CRASH_DIRS", None)
        env.pop("CRASH_MAX_DIRS", None)
        env.pop("CRASH_KEEP_S3", None)
        env.pop("CARGO_BUILD_JOBS", None)
        env.pop("BEDROCK_CRASH_DIR", None)
        env.pop("BEDROCK_CRASH_SEED", None)
        if extra_env:
            env.update(extra_env)
        return subprocess.run(
            ["bash", str(SCRIPTS / "crash.sh"), *args],
            env=env,
            capture_output=True,
            text=True,
            timeout=10,
        )

    def test_passing_sweep_removes_crash_dirs(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            output = self.run_crash(root, ["sweep", "2", "100"])
            self.assertEqual(output.returncode, 0, output.stdout + output.stderr)
            self.assertFalse((root / "tmp/bedrock-crash-100").exists())
            self.assertFalse((root / "tmp/bedrock-crash-101").exists())

    def test_keep_crash_dirs_preserves_passing_dir(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            output = self.run_crash(
                root,
                ["run"],
                extra_env={"BEDROCK_CRASH_SEED": "105", "KEEP_CRASH_DIRS": "1"},
            )
            self.assertEqual(output.returncode, 0, output.stdout + output.stderr)
            self.assertTrue((root / "tmp/bedrock-crash-105/faults.log").is_file())

    def test_failing_seed_preserves_crash_dir_while_passing_seed_is_cleaned(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            output = self.run_crash(
                root,
                ["sweep", "2", "200"],
                extra_env={"FAIL_SEED": "201"},
            )
            self.assertEqual(output.returncode, 1, output.stdout + output.stderr)
            self.assertFalse((root / "tmp/bedrock-crash-200").exists())
            self.assertTrue((root / "tmp/bedrock-crash-201/faults.log").is_file())

    def test_scenario_subcommands_clean_on_pass_and_preserve_on_keep_or_fail(self):
        for idx, subcommand in enumerate(
            ["volume", "operations", "cdn", "deploy", "kv"], start=300
        ):
            with self.subTest(subcommand=subcommand), tempfile.TemporaryDirectory() as directory:
                root = Path(directory)
                seed = str(idx)
                passed = self.run_crash(
                    root, [subcommand], extra_env={"BEDROCK_CRASH_SEED": seed}
                )
                self.assertEqual(passed.returncode, 0, passed.stdout + passed.stderr)
                self.assertFalse((root / f"tmp/bedrock-crash-{seed}").exists())

                kept = self.run_crash(
                    root,
                    [subcommand],
                    extra_env={"BEDROCK_CRASH_SEED": seed, "KEEP_CRASH_DIRS": "1"},
                )
                self.assertEqual(kept.returncode, 0, kept.stdout + kept.stderr)
                self.assertTrue((root / f"tmp/bedrock-crash-{seed}/faults.log").is_file())

                fail_seed = str(idx + 100)
                failed = self.run_crash(
                    root,
                    [subcommand],
                    extra_env={"BEDROCK_CRASH_SEED": fail_seed, "FAIL_SEED": fail_seed},
                )
                self.assertEqual(failed.returncode, 1, failed.stdout + failed.stderr)
                self.assertTrue(
                    (root / f"tmp/bedrock-crash-{fail_seed}/faults.log").is_file()
                )

    def test_prunes_retained_failure_dirs_to_max(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            tmpdir = root / "tmp"
            tmpdir.mkdir()
            for idx, mtime in enumerate((1000, 2000, 3000), start=1):
                old = tmpdir / f"bedrock-crash-old-{idx}"
                old.mkdir()
                (old / "faults.log").write_text("old\n")
                (old / ".crash-failed").write_text("")
                os.utime(old / ".crash-failed", (mtime, mtime))
            kept_on_purpose = tmpdir / "bedrock-crash-kept"
            kept_on_purpose.mkdir()
            os.utime(kept_on_purpose, (500, 500))
            output = self.run_crash(
                root,
                ["run"],
                extra_env={
                    "BEDROCK_CRASH_SEED": "999",
                    "FAIL_SEED": "999",
                    "CRASH_MAX_DIRS": "2",
                },
            )
            self.assertEqual(output.returncode, 1, output.stdout + output.stderr)
            kept = sorted(p.name for p in tmpdir.glob("bedrock-crash-*"))
            self.assertEqual(
                kept, ["bedrock-crash-999", "bedrock-crash-kept", "bedrock-crash-old-3"]
            )

    def test_cleans_s3_container_on_exit_and_caps_build_jobs(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            docker_log = root / "docker.log"
            jobs_file = root / "jobs.txt"
            fixtures = {
                "cargo": (
                    '#!/bin/bash\n'
                    'echo "$CARGO_BUILD_JOBS" > "$JOBS_FILE"\n'
                    'echo "Executable crash ($TEST_BIN)"\n'
                ),
                "docker": (
                    '#!/bin/bash\n'
                    'echo "$*" >> "$DOCKER_LOG"\n'
                    'if [ "$1" = "inspect" ]; then echo false; fi\n'
                ),
            }
            output = self.run_crash(
                root,
                ["run"],
                fixtures=fixtures,
                extra_env={
                    "BEDROCK_CRASH_SEED": "500",
                    "DOCKER_LOG": str(docker_log),
                    "JOBS_FILE": str(jobs_file),
                },
            )
            self.assertEqual(output.returncode, 0, output.stdout + output.stderr)
            self.assertEqual(jobs_file.read_text().strip(), "4")
            docker_lines = docker_log.read_text().splitlines()
            self.assertEqual(docker_lines[-1], "rm -f bedrock-crash-s3")
            self.assertEqual(docker_lines.count("rm -f bedrock-crash-s3"), 2)

    def test_leaves_an_s3_container_it_did_not_start(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            docker_log = root / "docker.log"
            fixtures = {
                "docker": (
                    '#!/bin/bash\n'
                    'echo "$*" >> "$DOCKER_LOG"\n'
                    'if [ "$1" = "inspect" ]; then echo true; fi\n'
                ),
            }
            output = self.run_crash(
                root,
                ["run"],
                fixtures=fixtures,
                extra_env={"BEDROCK_CRASH_SEED": "501", "DOCKER_LOG": str(docker_log)},
            )
            self.assertEqual(output.returncode, 0, output.stdout + output.stderr)
            self.assertNotIn("rm", docker_log.read_text().split())

    def test_remove_workerd_dir_on_pass_prune_and_rejects_unsafe_targets(self):
        pid = os.getpid()
        tmp_root = Path("/tmp")
        pass_dir = tmp_root / f"bw-601-{pid}"
        old_fail_dir = tmp_root / f"bw-602-{pid}"
        new_fail_dir = tmp_root / f"bw-603-{pid}"
        symlink_path = tmp_root / f"bw-604-{pid}"
        crash_stub = (
            '#!/bin/bash\n'
            'dir="${BEDROCK_CRASH_DIR:-${TMPDIR:-/tmp}/bedrock-crash-$BEDROCK_CRASH_SEED}"\n'
            'mkdir -p "$dir"\n'
            'echo "faults" > "$dir/faults.log"\n'
            'if [ -n "${WORKERD_MARKER:-}" ]; then\n'
            '  printf "%s\\n" "$WORKERD_MARKER" > "$dir/workerd-dir"\n'
            'fi\n'
            'if [ "$BEDROCK_CRASH_SEED" = "${FAIL_SEED:-}" ]; then\n'
            '  echo "seed $BEDROCK_CRASH_SEED broke invariant"\n'
            '  exit 1\n'
            'fi\n'
            'echo "CRASH seed=$BEDROCK_CRASH_SEED ok"\n'
        )
        try:
            with tempfile.TemporaryDirectory() as directory:
                root = Path(directory)
                fixtures = {"crash": crash_stub}

                pass_dir.mkdir()
                (pass_dir / "workerd.log").write_text("ok\n")
                passed = self.run_crash(
                    root,
                    ["deploy"],
                    fixtures=fixtures,
                    extra_env={
                        "BEDROCK_CRASH_SEED": "601",
                        "WORKERD_MARKER": str(pass_dir),
                    },
                )
                self.assertEqual(passed.returncode, 0, passed.stdout + passed.stderr)
                self.assertFalse(pass_dir.exists())

                old_fail_dir.mkdir()
                failed_old = self.run_crash(
                    root,
                    ["deploy"],
                    fixtures=fixtures,
                    extra_env={
                        "BEDROCK_CRASH_SEED": "602",
                        "FAIL_SEED": "602",
                        "WORKERD_MARKER": str(old_fail_dir),
                        "CRASH_MAX_DIRS": "1",
                    },
                )
                self.assertEqual(failed_old.returncode, 1, failed_old.stdout + failed_old.stderr)
                self.assertTrue(old_fail_dir.is_dir())
                old_marker = root / "tmp/bedrock-crash-602/.crash-failed"
                os.utime(old_marker, (1000, 1000))

                new_fail_dir.mkdir()
                failed_new = self.run_crash(
                    root,
                    ["deploy"],
                    fixtures=fixtures,
                    extra_env={
                        "BEDROCK_CRASH_SEED": "603",
                        "FAIL_SEED": "603",
                        "WORKERD_MARKER": str(new_fail_dir),
                        "CRASH_MAX_DIRS": "1",
                    },
                )
                self.assertEqual(failed_new.returncode, 1, failed_new.stdout + failed_new.stderr)
                self.assertFalse(old_fail_dir.exists())
                self.assertTrue(new_fail_dir.is_dir())

                outside = root / "outside-workerd"
                outside.mkdir()
                out_res = self.run_crash(
                    root,
                    ["deploy"],
                    fixtures=fixtures,
                    extra_env={
                        "BEDROCK_CRASH_SEED": "605",
                        "WORKERD_MARKER": str(outside),
                    },
                )
                self.assertEqual(out_res.returncode, 0, out_res.stdout + out_res.stderr)
                self.assertTrue(outside.is_dir())

                target = root / "symlink-target"
                target.mkdir()
                symlink_path.symlink_to(target)
                sym_res = self.run_crash(
                    root,
                    ["deploy"],
                    fixtures=fixtures,
                    extra_env={
                        "BEDROCK_CRASH_SEED": "604",
                        "WORKERD_MARKER": str(symlink_path),
                    },
                )
                self.assertEqual(sym_res.returncode, 0, sym_res.stdout + sym_res.stderr)
                self.assertTrue(symlink_path.is_symlink())
                self.assertTrue(target.is_dir())
        finally:
            if symlink_path.is_symlink():
                symlink_path.unlink()
            for path in (pass_dir, old_fail_dir, new_fail_dir):
                shutil.rmtree(path, ignore_errors=True)


if __name__ == "__main__":
    unittest.main()
