# SPDX-License-Identifier: LGPL-3.0-or-later
# Copyright (C) 2025-2026 OKESTRO AGI Co., Ltd. (오케스트로 AGI 주식회사)
"""리허설용 가상 AI반도체 (GPU·NPU 서버가 없는 PC에서 수집·표시 경로와 시험 절차를 미리 돌려 보기 위한 것).

실제 장치의 사용률 지표는 '지난 표본 구간 동안 연산이 돌던 시간의 비율'이다(nvidia-smi utilization.gpu는 표본 구간이
1/6초~1초). 가상 장치도 같은 방식으로, 부하 수준(0·0.5·1)의 이력을 지난 window_s 동안 평균해 사용률을 만든다.
조회 지연(query_ms)만큼 늦은 시점의 값을 돌려준다. 수치는 conf/rehearsal.json 의 가정값이다.
"""
import random
import threading
import time

LEVELS = {"off": 0.0, "light": 0.5, "full": 1.0}


class SimDevice:
    def __init__(self, dev, params, seed=0):
        self.dev = dev
        self.window = float(params["window_s"])
        self.query = float(params["query_ms"]) / 1000.0
        self.full_util = params.get("full_util", [96, 100])
        self.idle_util = params.get("idle_util", [0, 1])
        self.mem_total = int(params["mem_total_mib"])
        self.mem_idle = int(params["mem_idle_mib"])
        self.mem_load = int(params["mem_load_mib"])
        self.rng = random.Random(seed)
        self.lock = threading.Lock()
        self.hist = [(0.0, 0.0)]          # (시각, 부하 수준), 구간마다 일정
        self.level_name = "off"

    def set_level(self, name, t=None):
        t = time.time() if t is None else t
        with self.lock:
            self.hist.append((t, LEVELS[name]))
            self.level_name = name
            cut = t - 120                 # 2분 넘은 이력은 버린다
            while len(self.hist) > 2 and self.hist[1][0] < cut:
                self.hist.pop(0)
        return t

    def _avg(self, a, b):
        """[a, b] 구간의 평균 부하 수준."""
        with self.lock:
            h = list(self.hist)
        tot = 0.0
        for i, (t0, v) in enumerate(h):
            t1 = h[i + 1][0] if i + 1 < len(h) else float("inf")
            lo, hi = max(a, t0), min(b, t1)
            if hi > lo:
                tot += v * (hi - lo)
        return tot / (b - a)

    def read(self, now=None):
        now = time.time() if now is None else now
        t = now - self.query
        avg = self._avg(t - self.window, t)
        if avg <= 0:
            util = self.rng.randint(*self.idle_util)
        else:
            util = int(round(avg * self.rng.uniform(*self.full_util)))
        util = max(0, min(100, util))
        mem = self.mem_idle + (self.mem_load if self.level_name != "off" else 0)
        return {"util": util, "mem_used_mib": mem, "mem_total_mib": self.mem_total}
