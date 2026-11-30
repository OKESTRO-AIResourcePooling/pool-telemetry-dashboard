# SPDX-License-Identifier: LGPL-3.0-or-later
# Copyright (C) 2025-2026 OKESTRO AGI Co., Ltd. (오케스트로 AGI 주식회사)
from okestro_viz.telemetry import NOT_COLLECTED, Sample, TelemetryAggregator

T = 5000.0


def make():
    agg = TelemetryAggregator(window_sec=60)
    for i in range(10):
        agg.ingest(Sample("n1", "accel_util", 92 + i % 3, T + i))
        agg.ingest(Sample("n1", "mem_used_pct", 70, T + i))
        agg.ingest(Sample("n2", "accel_util", 3, T + i))
        agg.ingest(Sample("n2", "queue_depth", 0, T + i))
    agg.ingest(Sample("n1", "accel_util", 50, T - 500))          # 창 밖
    return agg


def test_window_stats():
    a = make().aggregate(now=T + 10)
    u = a["n1"]["accel_util"]
    assert u["n"] == 10 and u["max"] == 94 and u["min"] == 92 and u["last"] == 92 + 9 % 3
    assert u["avg"] == round(sum(92 + i % 3 for i in range(10)) / 10, 3)
    assert u["last_at"] == T + 9


def test_not_collected_is_explicit():
    a = make().aggregate(now=T + 10)
    assert a["n1"]["rdma_tx_mbps"] == NOT_COLLECTED
    assert a["n2"]["mem_used_pct"] == NOT_COLLECTED
    assert set(a["n1"]) >= {"accel_util", "mem_used_pct", "rdma_tx_mbps", "queue_depth"}


def test_extra_metric_and_declared_node():
    agg = make()
    agg.ingest(Sample("n1", "temp_c", 61.5, T + 5))
    agg.expect_node("n3")
    a = agg.aggregate(now=T + 10)
    assert a["n1"]["temp_c"]["last"] == 61.5
    assert all(v == NOT_COLLECTED for v in a["n3"].values())
    cov = agg.coverage(now=T + 10)
    assert cov["n3"] == {"collected": 0, "missing": 4}
    assert cov["n1"]["collected"] == 3


def test_window_expiry_and_now_zero():
    agg = TelemetryAggregator(window_sec=5)
    agg.ingest(Sample("n", "accel_util", 10, 0.0))
    assert agg.aggregate(now=0.0)["n"]["accel_util"]["n"] == 1      # now=0 도 '지금'으로 쓴다
    assert agg.aggregate(now=10.0)["n"]["accel_util"] == NOT_COLLECTED


def test_ingest_bounds_memory():
    agg = TelemetryAggregator(window_sec=1)
    for i in range(1000):
        agg.ingest(Sample("n", "accel_util", i, float(i)))
    assert len(agg.samples[("n", "accel_util")]) < 100
    assert agg.aggregate(now=999.0)["n"]["accel_util"]["last"] == 999


def test_clock_skew_tolerance():
    agg = TelemetryAggregator(window_sec=60, max_skew_sec=2)
    agg.ingest(Sample("n", "accel_util", 50, T + 1.5))       # 보고한 쪽 시계가 1.5초 앞섬
    agg.ingest(Sample("n", "accel_util", 70, T + 30))        # 먼 미래(재생 중인 기록 등)는 넣지 않는다
    u = agg.aggregate(now=T)["n"]["accel_util"]
    assert u["n"] == 1 and u["last"] == 50
