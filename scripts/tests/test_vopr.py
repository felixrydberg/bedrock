"""Linux lifecycle and command-status regressions: python3 -m unittest discover -s scripts/tests."""
import os
from pathlib import Path
import subprocess
import tempfile
import unittest


SCRIPTS = Path(__file__).resolve().parents[1]


@unittest.skipUnless(os.name == "posix", "requires Bash and Linux command utilities")
class SweepTests(unittest.TestCase):
    def run_vopr(self, root, args, fixtures=None, extra_env=None):
        commands = root / "bin"
        commands.mkdir(exist_ok=True)
        tmpdir = root / "tmp"
        tmpdir.mkdir(exist_ok=True)
        base_fixtures = {
            "cargo": '#!/bin/bash\necho "Executable vopr ($TEST_BIN)"\n',
            "git": '#!/bin/bash\nif [[ "$*" == *rev-parse* ]]; then echo testcommit; fi\n',
            "vopr": '#!/bin/bash\necho "VOPR seed=${BEDROCK_VOPR_SEED:-1} simulated=60s Storage: 2"\n',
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
            VOPR_REPORTS=str(root / "reports"),
            TEST_BIN=str(commands / "vopr"),
            TMPDIR=str(tmpdir),
        )
        env.pop("VOPR_JOBS", None)
        env.pop("VOPR_MAX_REPORTS", None)
        if extra_env:
            env.update(extra_env)
        return subprocess.run(
            ["bash", str(SCRIPTS / "vopr.sh"), *args],
            env=env,
            capture_output=True,
            text=True,
            timeout=10,
        )

    def test_passing_sweep_cleans_tmp_logs_and_writes_no_reports_or_metrics(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            output = self.run_vopr(root, ["sweep", "2"])
            self.assertEqual(output.returncode, 0, output.stdout + output.stderr)
            reports = root / "reports"
            self.assertFalse(reports.exists(), f"unexpected reports dir: {list(reports.glob('*')) if reports.exists() else []}")
            self.assertEqual(list((root / "tmp").iterdir()), [], "temporary sweep logs leaked")

    def test_failed_seed_writes_report_cleans_logs_and_prunes_to_max_reports(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            reports = root / "reports"
            reports.mkdir()
            for idx, mtime in enumerate((1000, 2000, 3000), start=1):
                old = reports / f"old-{idx}.md"
                old.write_text(f"# old {idx}\n")
                os.utime(old, (mtime, mtime))
            fixtures = {
                "vopr": '#!/bin/bash\necho "VOPR failed"\necho "now WARN expected failure"\nexit 1\n',
            }
            output = self.run_vopr(
                root,
                ["sweep", "1"],
                fixtures=fixtures,
                extra_env={"VOPR_MAX_REPORTS": "2"},
            )
            self.assertEqual(output.returncode, 1, output.stdout + output.stderr)
            self.assertIn("seed 1 FAILED", output.stdout)
            self.assertEqual(list(reports.glob("*.metrics")), [])
            kept = sorted(p.name for p in reports.glob("*.md"))
            self.assertEqual(kept, ["old-3.md", "testcommit-1.md"], output.stdout + output.stderr)
            self.assertEqual(list((root / "tmp").iterdir()), [], "temporary sweep logs leaked")

    def test_launcher_failure_cannot_report_success(self):
        self.run_launcher_failure(False)

    def test_launcher_failure_reports_failed_seed_and_cleans_logs(self):
        self.run_launcher_failure(True)

    def run_launcher_failure(self, failed_seed):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            fixtures = {
                "xargs": (
                    '#!/bin/bash\n'
                    'cat >/dev/null\n'
                    'logs="${!#}"\n'
                    'if [ "$FAILED_SEED" = 1 ]; then touch "$logs/1.failed"; "$TEST_BIN" > "$logs/1.log"; fi\n'
                    'exit 42\n'
                ),
                "vopr": '#!/bin/bash\necho "VOPR failed"\necho "now WARN expected failure"\n',
            }
            output = self.run_vopr(
                root,
                ["sweep", "1"],
                fixtures=fixtures,
                extra_env={"FAILED_SEED": "1" if failed_seed else "0"},
            )
            self.assertEqual(output.returncode, 1 if failed_seed else 42, output.stdout + output.stderr)
            reports = root / "reports"
            if failed_seed:
                self.assertIn("seed 1 FAILED", output.stdout)
                self.assertTrue((reports / "testcommit-1.md").is_file(), output.stdout + output.stderr)
                self.assertEqual(list(reports.glob("*.metrics")), [])
            else:
                self.assertFalse(reports.exists())
            self.assertEqual(list((root / "tmp").iterdir()), [], "temporary sweep logs leaked")

    def test_default_parallelism_capped_at_four_and_overridable(self):
        xargs_stub = (
            '#!/bin/bash\n'
            'cat >/dev/null\n'
            'while [ $# -gt 0 ]; do\n'
            '  if [ "$1" = "-P" ]; then echo "$2" > "$JOBS_FILE"; shift 2; continue; fi\n'
            '  shift\n'
            'done\n'
        )
        cases = [
            ("16", ["sweep", "2"], {}, "4"),
            ("2", ["sweep", "2"], {}, "2"),
            ("16", ["sweep", "2"], {"VOPR_JOBS": "3"}, "3"),
            ("16", ["sweep", "2", "1", "6"], {}, "6"),
        ]
        for nproc_val, args, extra_env, expected in cases:
            with self.subTest(nproc=nproc_val, args=args, extra_env=extra_env):
                with tempfile.TemporaryDirectory() as directory:
                    root = Path(directory)
                    jobs_file = root / "jobs.txt"
                    fixtures = {
                        "nproc": f'#!/bin/bash\necho {nproc_val}\n',
                        "xargs": xargs_stub,
                    }
                    env = dict(extra_env, JOBS_FILE=str(jobs_file))
                    output = self.run_vopr(root, args, fixtures=fixtures, extra_env=env)
                    self.assertEqual(output.returncode, 0, output.stdout + output.stderr)
                    self.assertEqual(jobs_file.read_text().strip(), expected)

    def test_profile_and_watch_subcommands_removed(self):
        self.assertFalse((SCRIPTS / "vopr-profile.py").exists())
        for subcommand in (["profile", "42"], ["watch"]):
            with self.subTest(subcommand=subcommand), tempfile.TemporaryDirectory() as directory:
                output = self.run_vopr(Path(directory), subcommand)
                self.assertEqual(output.returncode, 2)


if __name__ == "__main__":
    unittest.main()
