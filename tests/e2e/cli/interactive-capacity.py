#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Exercise interactive input and lifecycle headroom against a saturated replay store."""

import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import time

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "_support"))
from terminal import Terminal, binary_directory


def main():
    with tempfile.TemporaryDirectory(prefix="uc-capacity-") as directory:
        root = Path(directory)
        home = root / "uc"
        home.mkdir(mode=0o700)
        (home / "config.toml").write_text(
            "[requests]\nidempotency_records = 32\nidempotency_retention_millis = 30000\n"
        )
        env = {k: v for k, v in os.environ.items() if not k.startswith(("UC_", "UNDERCURRENT_"))}
        env.update(UNDERCURRENT_HOME=str(home), TERM="xterm-256color", HOME=directory)

        def cli(*args, check=True):
            result = subprocess.run([binary_directory() / "uc", *args], env=env, cwd=root,
                                    capture_output=True, text=True, timeout=30)
            if check:
                assert result.returncode == 0, (args, result.stderr)
            return result

        def pressure():
            page = json.loads(cli("--json", "debug", "persistence").stdout)
            return next(row["fields"] for row in page["items"] if row["identity"] == "idempotency")

        # Wait for a child-side receipt after each write so input coalescing
        # cannot turn the whole test into one request.
        program = (
            "import os, tty\n"
            "tty.setraw(0)\n"
            "print('READY', flush=True)\n"
            "with open('received', 'ab', buffering=0) as out:\n"
            "    while data := os.read(0, 1): out.write(data)\n"
        )
        received = root / "received"
        expected = bytearray()
        cli("daemon", "start")
        try:
            cli("start", "live", "--", sys.executable, "-u", "-c", program)
            cli("start", "other", "--", "/bin/cat")
            cli("group", "create", "work")
            cli("group", "add", "work", "live")
            initial = pressure()
            assert initial["items"] == initial["completed"] == 2 and initial["pending"] == 0, initial
            assert initial["limit"] == 32 and initial["reserved_records"] == 2, initial
            assert 0 < initial["reserved_bytes"] < initial["byte_limit"], initial
            for _ in range(28):
                cli("send", "other", "--raw", "--no-newline", "x")
            rejected = cli("send", "other", "blocked", check=False)
            assert rejected.returncode == 3 and "idempotency record capacity" in rejected.stderr, rejected
            saturated = pressure()
            assert saturated["completed"] == 30 and saturated["capacity_rejections"] == 1, saturated
            for command, args in (("attach", ["live"]), ("group", ["attach", "work"])):
                terminal = Terminal(env, root, *args, command=command)
                try:
                    terminal.expect(b"READY")
                    for _ in range(40):
                        terminal.send(b"x")
                        expected.extend(b"x")
                        deadline = time.monotonic() + 3
                        while not received.exists() or received.read_bytes() != expected:
                            assert terminal.process.poll() is None and time.monotonic() < deadline
                            time.sleep(.005)
                    # The first frame can precede the event reader installing
                    # SIGWINCH. Child receipts establish that polling has begun.
                    terminal.resize(30, 110)
                    deadline = time.monotonic() + 5
                    while True:
                        size = json.loads(cli("--json", "inspect", "live").stdout)["configuration"]["terminal"]
                        if size == {"columns": 110, "rows": 29}:
                            break
                        assert terminal.process.poll() is None and time.monotonic() < deadline, (command, size)
                        time.sleep(.02)
                    terminal.send(b"\x1bud")
                    terminal.exited(0)
                finally:
                    terminal.close()
                assert pressure() == saturated
            cli("stop", "other", "--force")
            assert pressure()["completed"] == 31
        finally:
            # The last reserved record must cover shutdown. If a regression
            # consumed it, let this isolated store expire before cleaning up.
            stopped = cli("daemon", "stop", check=False)
            if stopped.returncode and "capacity" in stopped.stderr:
                time.sleep(30.1)
                cli("daemon", "stop")
            assert stopped.returncode == 0, stopped.stderr
        print("PASS: interactive writes, resizes, lifecycle reserve and cache diagnostics")


if __name__ == "__main__":
    main()
