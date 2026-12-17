# SPDX-License-Identifier: LGPL-3.0-or-later
# Copyright (C) 2025-2026 OKESTRO AGI Co., Ltd. (오케스트로 AGI 주식회사)
import pytest

from okestro_viz.telemetry import AlertRule, Sample, TelemetryAggregator, classify_node

T = 5000.0


def agg_hot():
    agg = TelemetryAggregator(window_sec=60)
    for i in range(10):
        agg.ingest(Sample("n1", "accel_util", 92 + i % 3, T + i))
        agg.ingest(Sample("n2", "accel_util", 3, T + i))
        agg.ingest(Sample("n2", "queue_depth", 0, T + i))
    return agg


def test_classify_node():
    a = agg_hot().aggregate(now=T + 10)
    assert classify_node(a["n1"]) == "overloaded"
    assert classify_node(a["n2"]) == "idle"
    assert classify_node({}) == "unknown"
    assert classify_node({"accel_util": {"avg": 75}}) == "busy"
    assert classify_node({"accel_util": {"avg": 40}}) == "normal"
    assert classify_node({"accel_util": {"avg": 5}, "queue_depth": {"avg": 2}}) == "normal"     # 대기 작업이 있으면 유휴가 아니다
    assert classify_node({"accel_util": {"avg": 30}, "queue_depth": {"avg": 9}}) == "overloaded"


def test_alert_needs_duration():
    agg = agg_hot()
    rules = [AlertRule("accel_hot", "accel_util", ">", 90, for_sec=5, severity="critical")]
    assert agg.evaluate(rules, now=T + 10) == []            # 조건이 막 시작됨
    fired = agg.evaluate(rules, now=T + 16)
    assert [(e["node"], e["severity"]) for e in fired] == [("n1", "critical")]
    assert fired[0]["since"] == T + 10
    assert agg.evaluate(rules, now=T + 17)                   # 이어지는 동안은 계속 돌려준다
    assert [a["state"] for a in agg.alerts] == ["firing"]    # 이력에는 한 번만


def test_alert_resolves_and_reset():
    agg = agg_hot()
    rules = [AlertRule("accel_hot", "accel_util", ">=", 90)]
    assert agg.evaluate(rules, now=T + 10)
    agg.ingest(Sample("n1", "accel_util", 20, T + 11))
    assert agg.evaluate(rules, now=T + 11) == []
    assert [a["state"] for a in agg.alerts] == ["firing", "resolved"]
    assert agg.active_alerts() == []


def test_alert_on_window_stat_and_missing_metric():
    agg = agg_hot()
    rules = [AlertRule("avg_low", "accel_util", "<=", 5, stat="avg"),
             AlertRule("rdma_low", "rdma_tx_mbps", "<", 1)]            # 수집 안 된 지표는 평가하지 않는다
    fired = agg.evaluate(rules, now=T + 10)
    assert [(e["node"], e["rule"]) for e in fired] == [("n2", "avg_low")]


@pytest.mark.parametrize("kw", [{"op": "=>"}, {"stat": "p99"}, {"severity": "fatal"}, {"for_sec": -1},
                                {"threshold": "90"}, {"threshold": None}, {"threshold": True}, {"threshold": float("nan")}])
def test_rule_validation(kw):
    base = dict(name="r", metric="accel_util", op=">", threshold=1)
    base.update(kw)
    with pytest.raises(ValueError):
        AlertRule(**base)
