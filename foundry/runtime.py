"""One controller, one owned child, generation-fenced SQLite writes."""

import os
import subprocess
import sys
import sysconfig
import threading
from pathlib import Path

from .contract import Conflict, integer
from .source import ROOT, Catalog
from .store import Store


def child_interpreter():
    # Windows venv python.exe is a redirector that spawns a second process.
    # Launch the actual interpreter so the retained Popen PID is the worker PID.
    return getattr(sys, "_base_executable", sys.executable)


def child_environment():
    environment = os.environ.copy()
    environment["PYTHONPATH"] = os.pathsep.join([str(ROOT), sysconfig.get_path("purelib")])
    environment["PYTHONDONTWRITEBYTECODE"] = "1"
    return environment


class WorkspaceLock:
    def __init__(self, path):
        self.file = open(path, "a+b")
        try:
            self.file.seek(0)
            if os.name == "nt":
                import msvcrt

                msvcrt.locking(self.file.fileno(), msvcrt.LK_NBLCK, 1)
            else:
                import fcntl

                fcntl.flock(self.file.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
            if os.fstat(self.file.fileno()).st_size == 0:
                self.file.write(b"1")
                self.file.flush()
        except OSError as error:
            self.file.close()
            raise Conflict("Another controller owns this workspace") from error

    def close(self):
        if not self.file.closed:
            self.file.seek(0)
            if os.name == "nt":
                import msvcrt

                msvcrt.locking(self.file.fileno(), msvcrt.LK_UNLCK, 1)
            else:
                import fcntl

                fcntl.flock(self.file.fileno(), fcntl.LOCK_UN)
            self.file.close()


class Controller:
    def __init__(self, workspace):
        self.workspace = Path(workspace).resolve()
        self.workspace.mkdir(parents=True, exist_ok=True)
        self.lock = WorkspaceLock(self.workspace / "controller.lock")
        self.mutex = threading.RLock()
        self.active = None
        self.closed = False
        self.threads = []
        try:
            self.catalog = Catalog()
            self.store = Store(self.workspace / "state.sqlite", self.catalog)
            self.store.recover()
        except BaseException:
            self.lock.close()
            raise

    def status(self):
        with self.mutex:
            if self.active is None:
                return None
            return {
                "study": self.active["study"],
                "mode": self.active["mode"],
                "pid": self.active["process"].pid,
            }

    def start(self, study, mode, limit=0, rewind=False):
        integer(limit, "Record limit", 0, 20000)
        if type(rewind) is not bool:
            raise ValueError("Rewind must be a boolean")
        with self.mutex:
            if self.closed or self.active:
                raise Conflict("The workspace already has an active worker or is shutting down")
            token = self.store.begin(study, mode)
            command = [
                child_interpreter(),
                "-B",
                "-m",
                "foundry.worker",
                mode,
                "--database",
                str(self.store.path),
                "--study",
                study,
                "--token",
                token,
                "--limit",
                str(limit),
                "--owned",
            ]
            if rewind:
                command.append("--rewind")
            log = open(self.workspace / f"worker-{token}.log", "wb")
            process = None
            try:
                process = subprocess.Popen(
                    command,
                    cwd=ROOT,
                    stdin=subprocess.PIPE,
                    stdout=log,
                    stderr=subprocess.STDOUT,
                    env=child_environment(),
                    creationflags=subprocess.CREATE_NO_WINDOW if os.name == "nt" else 0,
                )
                active = {
                    "study": study,
                    "token": token,
                    "mode": mode,
                    "process": process,
                    "log": log,
                }
                self.active = active
                process.stdin.write(b"START\n")
                process.stdin.flush()
            except BaseException:
                if process:
                    process.kill()
                    process.wait(timeout=10)
                log.close()
                self.active = None
                self.store.finish(study, token, "error", "Could not launch owned worker")
                raise

            def monitor():
                timed_out = False
                try:
                    process.wait(timeout=300)
                except subprocess.TimeoutExpired:
                    timed_out = True
                    process.kill()
                    process.wait(timeout=10)
                finally:
                    process.stdin.close()
                    log.close()
                    with self.mutex:
                        if self.active is active:
                            try:
                                self.store.finish(
                                    study,
                                    token,
                                    "interrupted",
                                    "Worker exceeded five-minute deadline"
                                    if timed_out
                                    else f"Worker exited with code {process.returncode} before its final state",
                                )
                            except Conflict:
                                pass  # Worker or explicit pause already published its terminal state.
                            self.active = None

            thread = threading.Thread(target=monitor, daemon=True)
            self.threads = [prior for prior in self.threads if prior.is_alive()]
            self.threads.append(thread)
            thread.start()
            return self.status()

    def stop(self, study, crash=False):
        with self.mutex:
            active = self.active
            if active is None or active["study"] != study:
                raise Conflict("No owned worker is active for this study")
            if not crash:
                # Fence publication before terminating the owned process.
                self.store.pause(study)
            with self.store.connect(True) as db:
                self.store._action(
                    db,
                    study,
                    "process-kill" if crash else "process-stop",
                    {"pid": active["process"].pid, "mode": active["mode"]},
                )
            active["process"].kill()
        active["process"].wait(timeout=10)

    def close(self):
        with self.mutex:
            self.closed = True
            active = self.active
            if active:
                self.store.pause(active["study"])
                active["process"].kill()
        for thread in self.threads:
            thread.join(timeout=15)
            if thread.is_alive():
                raise RuntimeError("Owned worker did not terminate within shutdown budget")
        self.lock.close()
