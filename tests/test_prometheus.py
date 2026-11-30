# SPDX-License-Identifier: LGPL-3.0-or-later
# Copyright (C) 2025-2026 OKESTRO AGI Co., Ltd. (오케스트로 AGI 주식회사)
import re

from okestro_viz.telemetry import AlertRule, Sample, TelemetryAggregator, label_value, metric_name, render_prometheus

T = 5000.0
LINE = re.compile(r'^[a-zA-Z_:][a-zA-Z0-9_:]*\{([a-z_]+="(?:[^"\\]|\\.)*",?)*\} -?[0-9.e+]+$')


def sample_text(**kw):
    agg = TelemetryAggregator(window_sec=60)
    for i in range(10):
        agg.ingest(Sample("n1", "accel_util", 92 + i % 3, T + i))
        agg.ingest(Sample("n2", "accel_util", 3, T + i))
        agg.ingest(Sample("n2", "queue_depth", 0, T + i))
    return agg, render_prometheus(agg.aggregate(now=T + 10), **kw)


def test_values_and_collected_flags():
    _, txt = sample_text()
    assert 'okestro_telemetry_accel_util_avg{node="n1"} 92.9' in txt
    assert 'okestro_telemetry_accel_util_samples{node="n1"} 10' in txt
    assert 'okestro_telemetry_rdma_tx_mbps_collected{node="n1"} 0' in txt
    assert 'okestro_telemetry_rdma_tx_mbps_avg{node="n1"}' not in txt       # 수집 안 된 지표는 값을 내지 않는다
    assert 'okestro_telemetry_node_state{node="n2",state="idle"} 1' in txt
    assert 'okestro_telemetry_node_state{node="n2",state="busy"} 0' in txt


def test_exposition_format():
    _, txt = sample_text(prefix="okr_pool")
    names = set()
    for line in txt.strip().splitlines():
        if line.startswith("# TYPE "):
            _, _, name, kind = line.split()
            assert kind == "gauge" and name not in names
            names.add(name)
            continue
        assert LINE.match(line), line
        assert line.split("{")[0] in names                   # TYPE 줄이 먼저 나온다
    assert "okr_pool_accel_util_max" in names


def test_alerts_and_escaping():
    agg, _ = sample_text()
    fired = agg.evaluate([AlertRule("accel_hot", "accel_util", ">", 90)], now=T + 10)
    txt = render_prometheus(agg.aggregate(now=T + 10), alerts=fired)
    assert 'okestro_telemetry_alert_active{node="n1",rule="accel_hot",severity="warning"} 1' in txt
    assert label_value('a"b\\c\nd') == 'a\\"b\\\\c\\nd'
    assert metric_name("okr", "gpu-0.util") == "okr_gpu_0_util"
    assert metric_name("", "9x") == "_9x"
