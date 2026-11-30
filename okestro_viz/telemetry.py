# SPDX-License-Identifier: LGPL-3.0-or-later
# Copyright (C) 2025-2026 OKESTRO AGI Co., Ltd. (오케스트로 AGI 주식회사)
"""자원 상태 텔레메트리 집계.

Host·Node 에이전트와 RDMA 계층에서 올라오는 지표(가속기 사용률·메모리 사용률·RDMA 전송량·큐 깊이·온도 등)를
노드·지표 키로 받아 시간 창(기본 60초) 안의 평균·최대·최소·표본 수·최근값으로 집계한다.
수집 경로가 없는 지표는 임의값으로 채우지 않고 '수집 안 됨'(NOT_COLLECTED)으로 명시한다.
"""
from __future__ import annotations

import time
from dataclasses import dataclass, field
from typing import Dict, Iterable, List, Optional, Tuple

NOT_COLLECTED = "not_collected"
DEFAULT_METRICS = ("accel_util", "mem_used_pct", "rdma_tx_mbps", "queue_depth")


@dataclass
class Sample:
    node: str
    metric: str          # accel_util, mem_used_pct, rdma_tx_mbps, queue_depth, temp_c ...
    value: float
    at: float = field(default_factory=time.time)
    labels: Dict[str, str] = field(default_factory=dict)


def _now(now: Optional[float]) -> float:
    return time.time() if now is None else float(now)


class TelemetryAggregator:
    """노드·지표별 표본을 시간 창으로 유지하고 집계한다."""

    def __init__(self, window_sec: float = 60.0, expected_metrics: Iterable[str] = DEFAULT_METRICS,
                 nodes: Iterable[str] = ()):
        if window_sec <= 0:
            raise ValueError("window_sec must be positive")
        self.window = float(window_sec)
        self.expected = list(expected_metrics)
        self.nodes = set(nodes)               # 표본이 없어도 집계에 나타낼 노드 (모두 '수집 안 됨')
        self.samples: Dict[Tuple[str, str], List[Sample]] = {}

    def expect_node(self, node: str) -> None:
        self.nodes.add(node)

    def ingest(self, s: Sample) -> None:
        xs = self.samples.setdefault((s.node, s.metric), [])
        xs.append(s)
        if len(xs) > 64 and s.at - xs[0].at > 2 * self.window:      # 오래된 표본이 쌓이지 않게 한다
            cut = s.at - self.window
            self.samples[(s.node, s.metric)] = [x for x in xs if x.at >= cut]

    def ingest_many(self, samples: Iterable[Sample]) -> int:
        n = 0
        for s in samples:
            self.ingest(s)
            n += 1
        return n

    def _window(self, key: Tuple[str, str], now: float) -> List[Sample]:
        xs = [s for s in self.samples.get(key, []) if 0 <= now - s.at <= self.window]
        return sorted(xs, key=lambda s: s.at)

    def metrics_of(self, node: str) -> List[str]:
        extra = sorted({k[1] for k in self.samples if k[0] == node} - set(self.expected))
        return self.expected + extra

    def aggregate(self, now: Optional[float] = None) -> Dict[str, Dict[str, object]]:
        """노드별 {지표: {avg, max, min, n, last, last_at}} 또는 NOT_COLLECTED."""
        now = _now(now)
        out: Dict[str, Dict[str, object]] = {}
        for n in sorted({k[0] for k in self.samples} | self.nodes):
            row: Dict[str, object] = {}
            for m in self.metrics_of(n):
                xs = self._window((n, m), now)
                if not xs:
                    row[m] = NOT_COLLECTED
                    continue
                vals = [float(s.value) for s in xs]
                row[m] = {"avg": round(sum(vals) / len(vals), 3), "max": max(vals), "min": min(vals), "n": len(vals),
                          "last": vals[-1], "last_at": xs[-1].at}
            out[n] = row
        return out

    def coverage(self, now: Optional[float] = None) -> Dict[str, Dict[str, int]]:
        """노드별 수집 여부 요약: {collected, missing}."""
        cov = {}
        for n, row in self.aggregate(now).items():
            got = sum(1 for v in row.values() if isinstance(v, dict))
            cov[n] = {"collected": got, "missing": len(row) - got}
        return cov
