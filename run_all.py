#!/usr/bin/env python3
"""
run_all.py - bring the whole Kloud Kart pipeline up, down, or report on it.

    python run_all.py up                  # containers -> schema -> Spark ingester -> freshness alert -> dashboard -> status
    python run_all.py up --engine python  # the same with the plain Python ingester (ADR-004)
    python run_all.py status [--engine python]
    python run_all.py down                # stop the ingester, freshness alert and dashboard (data kept)
    python run_all.py down --containers   # ...and stop the containers too (volumes kept)

It only orchestrates: each step calls `docker compose` or one of the rehearsed
scripts in scripts/, in order, and stops at the first failure with a hint.
It never deletes data, volumes, checkpoints or landing files, and never reads
or prints .env values (the scripts and docker compose read .env themselves).

Requirements: Docker, and bash for the scripts (on Windows, Git Bash; found
next to git.exe, or set KK_BASH to its path). Standard library only.
"""

from __future__ import annotations

import argparse
import os
import shutil
import subprocess
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parent
ENV = {**os.environ, "MSYS_NO_PATHCONV": "1"}  # Git Bash: don't rewrite /opt/... paths
ENGINES = {
    "spark": {
        "start": ["scripts/start_spark_ingester.sh", "v1"],
        "stop": ["scripts/stop_spark_ingester.sh"],
        "process": "spark_ingester.py",
        "status": "v1",
    },
    "python": {
        "start": ["scripts/start_python_ingester.sh"],
        "stop": ["scripts/stop_python_ingester.sh"],
        "process": "python_ingester.py",
        "status": "python",
    },
}


class StepFailed(Exception):
    pass


def say(msg: str) -> None:
    print(f"[{time.strftime('%H:%M:%S')}] {msg}", flush=True)


def find_bash() -> str:
    """Git Bash on Windows (not WSL's bash.exe, which runs in a different environment); plain bash elsewhere."""
    if os.environ.get("KK_BASH"):
        return os.environ["KK_BASH"]
    if os.name != "nt":
        return shutil.which("bash") or "bash"
    git = shutil.which("git")
    if git:
        for parent in Path(git).resolve().parents:
            for cand in (parent / "bin" / "bash.exe", parent / "usr" / "bin" / "bash.exe"):
                if cand.exists():
                    return str(cand)
    for cand in (
        Path(os.environ.get("ProgramFiles", r"C:\Program Files")) / "Git" / "bin" / "bash.exe",
        Path(os.environ.get("LOCALAPPDATA", "")) / "Programs" / "Git" / "bin" / "bash.exe",
    ):
        if cand.exists():
            return str(cand)
    raise StepFailed(
        "Git Bash not found. Install Git for Windows, or set KK_BASH to the full path of bash.exe."
    )


def run(
    cmd: list[str], *, check: bool = True, capture: bool = False, hint: str = ""
) -> subprocess.CompletedProcess:
    r = subprocess.run(
        cmd, cwd=ROOT, env=ENV, text=True, encoding="utf-8", errors="replace", capture_output=capture
    )
    if check and r.returncode != 0:
        out = (r.stdout or "") + (r.stderr or "") if capture else ""
        raise StepFailed(
            f"`{' '.join(cmd)}` failed (exit {r.returncode}).{(' ' + hint) if hint else ''}"
            + (f"\n{out.strip()[-1500:]}" if out.strip() else "")
        )
    return r


def script(path: str, *args: str, check: bool = True, hint: str = "") -> subprocess.CompletedProcess:
    return run([find_bash(), path, *args], check=check, hint=hint)


def running(process: str) -> bool:
    r = run(["docker", "compose", "exec", "-T", "spark", "pgrep", "-f", process], check=False, capture=True)
    return r.returncode == 0


def wait_db_healthy(timeout: int = 120) -> None:
    cid = run(["docker", "compose", "ps", "-q", "db"], capture=True).stdout.strip()
    if not cid:
        raise StepFailed(
            "The db container is not running. Check `docker compose ps` and `docker compose logs db`."
        )
    end, status = time.time() + timeout, ""
    while time.time() < end:
        status = run(
            ["docker", "inspect", "--format", "{{.State.Health.Status}}", cid], check=False, capture=True
        ).stdout.strip()
        if status == "healthy":
            return
        time.sleep(2)
    raise StepFailed(
        f"Database not healthy after {timeout} s (last status: {status!r}). Check `docker compose logs db`."
    )


def up(engine: str) -> None:
    if not (ROOT / ".env").exists():
        raise StepFailed(
            "No .env. Copy .env.example to .env and fill in the passwords yourself (never commit it)."
        )
    other = "python" if engine == "spark" else "spark"

    say("1/7 containers: docker compose up -d")
    run(["docker", "compose", "up", "-d"], hint="Is Docker Desktop running?")

    say("2/7 waiting for the database to report healthy")
    wait_db_healthy()

    say("3/7 schema: scripts/apply_sql.sh (safe to repeat)")
    script("scripts/apply_sql.sh", hint="See the SQL error above.")

    say(f"4/7 ingester: {engine}")
    if running(ENGINES[other]["process"]):
        raise StepFailed(
            f"The {other} ingester is running. Run one engine at a time (runbook 2a): "
            f"`python run_all.py down` first, or start with --engine {other}."
        )
    if running(ENGINES[engine]["process"]):
        say(f"    {engine} ingester already running; leaving it as it is")
    else:
        script(*ENGINES[engine]["start"], hint="The start script printed the job's own error above.")

    say("5/7 freshness alert (independent container) + Mailpit inbox at http://localhost:8025")
    script(
        "scripts/start_freshness_alert.sh", hint="Check that the db container is up and .env has PGPASSWORD."
    )

    say("6/7 dashboard (read-only, this machine only) at http://localhost:8050")
    script("scripts/start_dashboard.sh", check=False)

    say("7/7 status")
    script("scripts/status.sh", ENGINES[engine]["status"], check=False)
    say(
        "UP. Feed: python event_generator.py --cohort <your-cohort> --out ./landing   "
        "Proof: docker compose exec spark python3 /opt/kloudkart/jobs/checks/reconcile.py --wait-idle 120"
    )


def down(containers: bool) -> None:
    say("stopping ingesters (a batch in progress commits or rolls back; both are safe)")
    for name, e in ENGINES.items():
        if running(e["process"]):
            script(*e["stop"], check=False)
        else:
            say(f"    {name} ingester not running")
    say("stopping the freshness alert")
    run(["docker", "rm", "-f", "kloudkart_freshness"], check=False, capture=True)
    say("stopping the dashboard")
    run(["docker", "rm", "-f", "kloudkart_dashboard"], check=False, capture=True)
    if containers:
        say("stopping containers (volumes, checkpoints and landing files are kept)")
        run(["docker", "compose", "--profile", "alerts", "stop"])
    say("DOWN.")


def main() -> int:
    ap = argparse.ArgumentParser(
        description=__doc__.split("\n\n")[0].strip(), formatter_class=argparse.RawDescriptionHelpFormatter
    )
    sub = ap.add_subparsers(dest="cmd", required=True)
    p_up = sub.add_parser("up", help="start everything")
    p_up.add_argument("--engine", choices=ENGINES, default="spark")
    p_st = sub.add_parser("status", help="health at a glance (scripts/status.sh)")
    p_st.add_argument("--engine", choices=ENGINES, default="spark")
    p_dn = sub.add_parser("down", help="stop the ingester, freshness alert and dashboard")
    p_dn.add_argument("--containers", action="store_true", help="also stop the containers (data kept)")
    a = ap.parse_args()
    try:
        if a.cmd == "up":
            up(a.engine)
        elif a.cmd == "status":
            script("scripts/status.sh", ENGINES[a.engine]["status"], check=False)
        else:
            down(a.containers)
    except StepFailed as e:
        say(f"FAILED: {e}")
        return 1
    except FileNotFoundError as e:
        say(f"FAILED: {e.filename or e} not found. Is Docker installed and on PATH?")
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
