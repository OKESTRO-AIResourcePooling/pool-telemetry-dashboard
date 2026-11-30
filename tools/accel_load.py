#!/usr/bin/env python3
# SPDX-License-Identifier: LGPL-3.0-or-later
# Copyright (C) 2025-2026 OKESTRO AGI Co., Ltd. (오케스트로 AGI 주식회사)
"""시험용 부하 작업 (노드 에이전트가 장치마다 하나씩 미리 띄워 둔다).

  python3 accel_load.py --backend cuda --index 0          GPU: PyTorch 행렬 곱 반복 (PyTorch·CUDA 필요)
  python3 accel_load.py --backend command -- <명령…>       임의 장치: 계속 연산하는 작업 명령을 띄워 두고 일시정지·재개로 부하를 바꾼다

표준 입력으로 수준을 받는다: off(멈춤) · light(50% 시간 비율) · full(쉬지 않고 연산) · quit.
수준이 장치에 실제로 적용된 직후 'LEVEL <수준> <유닉스 시각>'을 출력한다. 준비가 끝나면 'READY'를 출력한다.
초기화(라이브러리 적재·장치 준비·모델 적재)는 READY 전에 끝내므로 측정 시간에 들어가지 않는다.
"""
import argparse
import os
import signal
import subprocess
import sys
import threading
import time

LIGHT_PERIOD = 0.2       # light: 0.2초 주기에 절반만 연산


def say(*a):
    print(*a, flush=True)


class Cuda:
    def __init__(self, index, size):
        import torch                                   # 실제 GPU 서버의 PyTorch
        self.torch = torch
        self.dev = torch.device(f"cuda:{index}")
        self.a = torch.randn(size, size, device=self.dev, dtype=torch.float16)
        self.b = torch.randn(size, size, device=self.dev, dtype=torch.float16)
        for _ in range(3):
            (self.a @ self.b)
        torch.cuda.synchronize(self.dev)

    def burst(self, seconds):
        end = time.time() + seconds
        while time.time() < end:
            for _ in range(8):
                self.c = self.a @ self.b
            self.torch.cuda.synchronize(self.dev)

    def first(self):
        self.c = self.a @ self.b                     # 첫 연산을 넣은 시각을 적용 시각으로 본다

    def idle(self):
        self.torch.cuda.synchronize(self.dev)        # 넣어 둔 연산이 끝난 시각을 멈춘 시각으로 본다


class Command:
    def __init__(self, cmd, warmup):
        self.p = subprocess.Popen(cmd, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, start_new_session=True)
        time.sleep(warmup)                           # 모델 적재 등 준비 시간
        if self.p.poll() is not None:
            raise RuntimeError(f"작업 명령이 끝나 버림 (종료 코드 {self.p.returncode})")
        self.stopped = False
        self.idle()

    def _sig(self, s):
        os.killpg(self.p.pid, s)

    def first(self):
        self._sig(signal.SIGCONT)
        self.stopped = False

    def idle(self):
        self._sig(signal.SIGSTOP)
        self.stopped = True

    def burst(self, seconds):
        if self.stopped:
            self.first()
        time.sleep(seconds)

    def close(self):
        try:
            self._sig(signal.SIGCONT)
            self._sig(signal.SIGTERM)
        except ProcessLookupError:
            pass


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--backend", choices=["cuda", "command"], required=True)
    ap.add_argument("--index", type=int, default=0)
    ap.add_argument("--size", type=int, default=4096)
    ap.add_argument("--warmup-s", type=float, default=30)
    ap.add_argument("cmd", nargs=argparse.REMAINDER)
    a = ap.parse_args()
    try:
        if a.backend == "cuda":
            w = Cuda(a.index, a.size)
        else:
            cmd = a.cmd[1:] if a.cmd[:1] == ["--"] else a.cmd
            w = Command(cmd, a.warmup_s)
    except Exception as e:
        say(f"ERROR {e}")
        return 1
    level = {"v": "off"}
    lock = threading.Condition()

    def worker():
        while True:
            with lock:
                while level["v"] == "off":
                    lock.wait()
                v = level["v"]
                if v == "quit":
                    return
            if v == "full":
                w.burst(0.05)
            else:                                     # light
                w.burst(LIGHT_PERIOD / 2)
                w.idle()
                time.sleep(LIGHT_PERIOD / 2)

    threading.Thread(target=worker, daemon=True).start()
    say("READY")
    for line in sys.stdin:
        cmd = line.strip()
        if cmd not in ("off", "light", "full", "quit"):
            continue
        with lock:
            prev = level["v"]
            level["v"] = cmd
            lock.notify_all()
        if cmd == "quit":
            break
        if cmd == "off":
            time.sleep(0.06)                          # 진행 중이던 연산 묶음이 끝나기를 기다린다
            w.idle()
        elif prev == "off":
            w.first()
        say(f"LEVEL {cmd} {time.time():.6f}")
    if hasattr(w, "close"):
        w.close()
    return 0


if __name__ == "__main__":
    sys.exit(main())
