# SPDX-License-Identifier: LGPL-3.0-or-later
# Copyright (C) 2025-2026 OKESTRO AGI Co., Ltd. (오케스트로 AGI 주식회사)
"""자원 상태 텔레메트리 집계 및 유휴·과부하 상태 판정·알림.

Host·Node 에이전트와 RDMA 계층에서 올라오는 지표(가속기 사용률·메모리 사용률·RDMA 전송량·큐 깊이·온도 등)를
노드·지표 키로 받아 시간 창(기본 60초) 안의 평균·최대·최소·표본 수·최근값으로 집계한다.
수집 경로가 없는 지표는 임의값으로 채우지 않고 '수집 안 됨'(NOT_COLLECTED)으로 명시한다.
집계 결과로 노드를 idle / normal / busy / overloaded 로 판정하고(classify_node), 임계값과 지속 시간 조건을 가진
알림 규칙(AlertRule)을 평가해 조건이 지속된 경우에만 심각도가 붙은 알림 이벤트를 만든다.
대시보드·Prometheus 연동을 위해 집계를 텍스트 노출 형식으로 렌더링하며 수집 여부 지표를 함께 내보낸다(render_prometheus).
"""
from __future__ import annotations

import math
import operator
import re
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


OPS = {">": operator.gt, ">=": operator.ge, "<": operator.lt, "<=": operator.le, "==": operator.eq, "!=": operator.ne}
SEVERITIES = ("info", "warning", "critical")


@dataclass
class AlertRule:
    name: str
    metric: str
    op: str               # > >= < <= == !=
    threshold: float
    for_sec: float = 0.0  # 조건이 이 시간 이상 이어져야 알린다
    severity: str = "warning"
    stat: str = "last"    # 비교할 집계값: last | avg | max | min

    def __post_init__(self):
        if self.op not in OPS:
            raise ValueError(f"{self.name}: unknown operator {self.op!r} (use one of {', '.join(OPS)})")
        if self.stat not in ("last", "avg", "max", "min"):
            raise ValueError(f"{self.name}: unknown stat {self.stat!r}")
        if self.severity not in SEVERITIES:
            raise ValueError(f"{self.name}: unknown severity {self.severity!r}")
        if self.for_sec < 0:
            raise ValueError(f"{self.name}: for_sec must be >= 0")
        t = self.threshold
        if isinstance(t, bool) or not isinstance(t, (int, float)) or not math.isfinite(t):
            raise ValueError(f"{self.name}: threshold must be a finite number, got {t!r}")

    def hit(self, value: float) -> bool:
        return OPS[self.op](float(value), float(self.threshold))


def _now(now: Optional[float]) -> float:
    return time.time() if now is None else float(now)


class TelemetryAggregator:
    """노드·지표별 표본을 시간 창으로 유지하고 집계한다."""

    def __init__(self, window_sec: float = 60.0, expected_metrics: Iterable[str] = DEFAULT_METRICS,
                 nodes: Iterable[str] = (), max_skew_sec: float = 5.0):
        if window_sec <= 0:
            raise ValueError("window_sec must be positive")
        self.window = float(window_sec)
        self.skew = float(max_skew_sec)       # 보고한 쪽 시계가 앞서 있어도 이만큼 미래의 표본은 창에 넣는다
        self.expected = list(expected_metrics)
        self.nodes = set(nodes)               # 표본이 없어도 집계에 나타낼 노드 (모두 '수집 안 됨')
        self.samples: Dict[Tuple[str, str], List[Sample]] = {}
        self._breach_since: Dict[Tuple[str, str], float] = {}
        self._active: Dict[Tuple[str, str], Dict[str, object]] = {}
        self.alerts: List[Dict[str, object]] = []          # 알림 이력 (발생·해소)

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
        xs = [s for s in self.samples.get(key, []) if -self.skew <= now - s.at <= self.window]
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

    def evaluate(self, rules: Iterable[AlertRule], now: Optional[float] = None) -> List[Dict[str, object]]:
        """규칙 평가. 조건이 for_sec 이상 이어지면 알림 이벤트를 돌려준다(조건이 이어지는 동안 매번 돌려준다).

        처음 발생한 알림과 조건이 풀려 해소된 알림은 이력(alerts)에 한 번씩 남는다(state = firing / resolved).
        지표가 수집되지 않으면 그 규칙은 평가하지 않는다(수집 안 됨을 정상이나 이상으로 간주하지 않는다).
        """
        now = _now(now)
        agg = self.aggregate(now)
        fired = []
        for node, row in agg.items():
            for r in rules:
                v = row.get(r.metric)
                if not isinstance(v, dict):
                    continue
                cur = float(v[r.stat])
                key = (node, r.name)
                if r.hit(cur):
                    since = self._breach_since.setdefault(key, now)
                    if now - since >= r.for_sec:
                        ev = {"at": now, "node": node, "rule": r.name, "metric": r.metric, "stat": r.stat, "value": cur,
                              "op": r.op, "threshold": r.threshold, "severity": r.severity, "since": since}
                        fired.append(ev)
                        if key not in self._active:
                            self._active[key] = ev
                            self.alerts.append(dict(ev, state="firing"))
                else:
                    self._breach_since.pop(key, None)
                    if key in self._active:
                        first = self._active.pop(key)
                        self.alerts.append({"at": now, "node": node, "rule": r.name, "metric": r.metric, "value": cur,
                                            "severity": r.severity, "since": first["since"], "state": "resolved"})
        return fired

    def active_alerts(self) -> List[Dict[str, object]]:
        return list(self._active.values())


def classify_node(row: Dict[str, object], idle_below: float = 10.0, busy_above: float = 70.0, overload_above: float = 90.0,
                  queue_overload: float = 8.0) -> str:
    """가속기 사용률 평균과 큐 깊이로 노드 상태를 판정한다.

    overloaded: 사용률 ≥ overload_above 또는 큐 깊이 ≥ queue_overload
    busy:       사용률 ≥ busy_above
    idle:       사용률 < idle_below 이고 대기 작업 없음
    normal:     그 밖
    unknown:    사용률이 수집되지 않음
    """
    u = row.get("accel_util")
    if not isinstance(u, dict):
        return "unknown"
    avg = float(u["avg"])
    q = row.get("queue_depth")
    qd = float(q["avg"]) if isinstance(q, dict) else 0.0
    if avg >= overload_above or qd >= queue_overload:
        return "overloaded"
    if avg >= busy_above:
        return "busy"
    if avg < idle_below and qd == 0:
        return "idle"
    return "normal"


NODE_STATES = ("idle", "normal", "busy", "overloaded", "unknown")


_RULE_REQUIRED = ("name", "metric", "op", "threshold")
_RULE_OPTIONAL = ("for_sec", "severity", "stat")


def rules_from_config(items: Iterable[Dict[str, object]], metrics: Optional[Iterable[str]] = None) -> List[AlertRule]:
    """설정 파일의 규칙 목록 → AlertRule 목록. '_' 로 시작하는 키(설명)는 무시하고, 잘못된 규칙은 ValueError.

    metrics 를 주면 그 목록에 없는 지표를 쓰는 규칙도 ValueError 로 거부한다(집계하지 않는 지표의 규칙은 평가되지 않으므로).
    """
    known = None if metrics is None else tuple(metrics)
    out = []
    for it in items:
        kw = {k: v for k, v in it.items() if not k.startswith("_")}
        name = kw.get("name", "?")
        unknown = set(kw) - set(_RULE_REQUIRED) - set(_RULE_OPTIONAL)
        if unknown:
            raise ValueError(f"{name}: unknown keys {sorted(unknown)}")
        missing = [k for k in _RULE_REQUIRED if k not in kw]
        if missing:
            raise ValueError(f"{name}: missing keys {missing}")
        if known is not None and kw["metric"] not in known:
            raise ValueError(f"{name}: unknown metric {kw['metric']!r} (aggregated metrics: {', '.join(known)})")
        out.append(AlertRule(**kw))
    names = [r.name for r in out]
    if len(names) != len(set(names)):
        raise ValueError("duplicate rule names")
    return out


_NAME_BAD = re.compile(r"[^a-zA-Z0-9_:]")


def metric_name(*parts: str) -> str:
    """Prometheus 지표 이름 규칙([a-zA-Z_:][a-zA-Z0-9_:]*)에 맞게 바꾼다."""
    n = _NAME_BAD.sub("_", "_".join(p for p in parts if p))
    return n if n and not n[0].isdigit() else "_" + n


def label_value(v: object) -> str:
    """레이블 값 이스케이프 (역슬래시, 큰따옴표, 줄바꿈)."""
    return str(v).replace("\\", "\\\\").replace('"', '\\"').replace("\n", "\\n")


def render_prometheus(agg: Dict[str, Dict[str, object]], prefix: str = "okestro_telemetry",
                      alerts: Optional[Iterable[Dict[str, object]]] = None, key_label: str = "node", **classify_kw) -> str:
    """집계를 Prometheus 텍스트 노출 형식(0.0.4)으로 렌더링한다.

    지표마다 <prefix>_<지표>_{avg,max,min,last,samples} 와 수집 여부 <prefix>_<지표>_collected(1·0)를 낸다.
    수집 안 된 지표는 값 없이 _collected 0 만 낸다(0 으로 채우지 않는다).
    노드 상태는 <prefix>_node_state{node, state} 를 상태마다 1·0 으로 낸다. alerts 를 주면 <prefix>_alert_active 를 낸다.
    key_label 은 집계 키를 나타낼 레이블 이름이다(장치 단위로 집계했으면 "device").
    """
    by_metric: Dict[str, List[str]] = {}

    def put(name: str, labels: Dict[str, object], value: object) -> None:
        lb = ",".join(f'{k}="{label_value(v)}"' for k, v in labels.items())
        by_metric.setdefault(name, []).append(f"{name}{{{lb}}} {value}")

    for node, row in agg.items():
        for m, v in row.items():
            if isinstance(v, dict):
                for stat in ("avg", "max", "min", "last"):
                    put(metric_name(prefix, m, stat), {key_label: node}, v[stat])
                put(metric_name(prefix, m, "samples"), {key_label: node}, v["n"])
            put(metric_name(prefix, m, "collected"), {key_label: node}, 1 if isinstance(v, dict) else 0)
        st = classify_node(row, **classify_kw)
        for s in NODE_STATES:
            put(metric_name(prefix, "node_state"), {key_label: node, "state": s}, 1 if s == st else 0)
    for a in alerts or ():
        put(metric_name(prefix, "alert_active"), {key_label: a["node"], "rule": a["rule"], "severity": a["severity"]}, 1)
    lines: List[str] = []
    for name in sorted(by_metric):
        kind = "gauge"
        lines.append(f"# TYPE {name} {kind}")
        lines.extend(by_metric[name])
    return "\n".join(lines) + "\n"
