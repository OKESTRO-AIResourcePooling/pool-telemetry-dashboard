# SPDX-License-Identifier: LGPL-3.0-or-later
# Copyright (C) 2025-2026 OKESTRO AGI Co., Ltd. (오케스트로 AGI 주식회사)
import os
import subprocess
import sys
import time

import pytest

TOOL = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "tools", "accel_load.py")


@pytest.mark.skipif(os.name != "posix", reason="일시정지·재개 신호(SIGSTOP·SIGCONT) 필요")
def test_command_backend_protocol():
    p = subprocess.Popen([sys.executable, TOOL, "--backend", "command", "--warmup-s", "0.2", "--", "sleep", "30"],
                         stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True, bufsize=1)
    try:
        assert p.stdout.readline().strip() == "READY"
        for lv in ("full", "light", "off"):
            t = time.time()
            p.stdin.write(lv + "\n")
            p.stdin.flush()
            word, got, ts = p.stdout.readline().split()
            assert word == "LEVEL" and got == lv and t - 1 <= float(ts) <= time.time() + 1
        p.stdin.write("bogus\nquit\n")                 # 모르는 명령은 무시한다
        p.stdin.flush()
        assert p.wait(timeout=10) == 0
    finally:
        if p.poll() is None:
            p.kill()


def test_command_backend_reports_failed_job():
    p = subprocess.run([sys.executable, TOOL, "--backend", "command", "--warmup-s", "0.3", "--", sys.executable, "-c", "pass"],
                       capture_output=True, text=True, timeout=20)
    assert p.returncode == 1 and p.stdout.startswith("ERROR")
