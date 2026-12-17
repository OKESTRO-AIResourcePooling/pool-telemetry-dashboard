# SPDX-License-Identifier: LGPL-3.0-or-later
# Copyright (C) 2025-2026 OKESTRO AGI Co., Ltd. (오케스트로 AGI 주식회사)
import json
import re
import threading
import time
import urllib.request

import pytest

from okestro_viz import collector, conf
from conftest import serve


def sample(dev, util, t, mem=(0, 1000)):
    return {"device": dev, "kind": "GPU", "model": "m", "util": util, "mem_used_mib": mem[0], "mem_total_mib": mem[1], "jobs": [], "t_sample": t}


@pytest.fixture
def hub(sim_cluster, tmp_path):
    return collector.Hub(log_path=str(tmp_path / "events.jsonl"))


def test_transitions_acks_and_log(hub, tmp_path):
    assert len(hub.devices) == 4 and all(d["state"] == "unknown" for d in hub.devices.values())
    hub.ingest({"node": "node-a", "samples": [sample("gpu0", 0, 10.0), sample("npu0", 50, 10.0)]}, t_recv=10.1)
    hub.ingest({"node": "node-a", "samples": [sample("gpu0", 97, 10.5), sample("npu0", 50, 10.5)]}, t_recv=10.6)
    tr = [(x["device"], x["from"], x["to"]) for x in hub.transitions]
    assert tr == [("node-a/gpu0", "unknown", "idle"), ("node-a/npu0", "unknown", "normal"), ("node-a/gpu0", "idle", "overload")]
    assert hub.devices["node-a/gpu0"]["since"] == 10.6 and hub.seq == 2
    hub.ack({"client": "c1", "seq": 2, "shown": [{"d": "node-a/gpu0", "s": "overload", "u": 97}], "t_client": 10.7}, t_recv=10.8)
    lg = hub.log_since(10.5)
    assert [x["to"] for x in lg["transitions"]] == ["overload"] and lg["acks"][0]["device"] == "node-a/gpu0"
    lines = [json.loads(x) for x in (tmp_path / "events.jsonl").read_text(encoding="utf-8").splitlines()]
    assert [x["ev"] for x in lines] == ["transition"] * 3 + ["ack"]


def test_unknown_device_and_metrics(hub):
    hub.ingest({"node": "node-z", "label": "?", "samples": [sample("x9", 5, 1.0)]}, t_recv=1.0)
    assert "node-z/x9" in hub.devices and hub.devices["node-z/x9"]["state"] == "idle"
    hub.ingest({"node": "node-a", "samples": [sample("gpu0", 20, 1.0, mem=(950, 1000))]}, t_recv=1.0)
    m = hub.metrics()
    assert 'okestro_viz_device_state{device="node-a/gpu0",kind="GPU",state="overload"} 1' in m    # 메모리 95%
    assert "okestro_viz_dashboard_clients 0" in m


def test_client_liveness(hub):
    hub.hello({"client": "c1", "on_screen": True, "visible": True}, time.time(), "127.0.0.1")
    st = hub.state()
    assert st["clients"][0]["alive"] is False                    # 스트림 연결 전
    import queue
    q = queue.Queue()
    hub.subscribe(q, "c1")
    assert hub.state()["clients"][0]["alive"] is True
    hub.unsubscribe(q)
    assert hub.state()["clients"][0]["sse"] == 0


def test_http_page_stream_and_ingest(sim_cluster, hub):
    port = sim_cluster["collector"]["port"]
    srv = serve(collector.handler(hub, collector.page_for(hub)), port)
    base = f"http://127.0.0.1:{port}"
    try:
        page = urllib.request.urlopen(base + "/", timeout=5).read().decode("utf-8")
        assert '"idle_below": 10' in page and "/*{{CONFIG}}*/" not in page and "{{VERSION}}" not in page
        got = []
        resp = urllib.request.urlopen(base + "/api/stream?client=t1", timeout=10)

        def reader():
            for raw in resp:
                line = raw.decode("utf-8").strip()
                if line.startswith("data: "):
                    got.append(json.loads(line[6:]))
                    if len(got) == 2:
                        return
        th = threading.Thread(target=reader, daemon=True)
        th.start()
        end = time.time() + 5
        while not got and time.time() < end:
            time.sleep(0.02)
        body = json.dumps({"node": "node-b", "samples": [sample("gpu1", 99, time.time())]}).encode()
        urllib.request.urlopen(urllib.request.Request(base + "/api/ingest", body, {"Content-Type": "application/json"}, method="POST"), timeout=5)
        th.join(5)
        assert len(got) == 2 and got[0]["seq"] == 0 and got[1]["seq"] == 1
        assert next(d for d in got[1]["devices"] if d["id"] == "node-b/gpu1")["state"] == "overload"
        st = json.loads(urllib.request.urlopen(base + "/api/state", timeout=5).read())
        assert st["component"] == "okestro-viz" and any(c["client"] == "t1" for c in st["clients"])
        assert "okestro_viz_device_utilization_percent" in urllib.request.urlopen(base + "/metrics", timeout=5).read().decode()
        resp.close()
    finally:
        srv.shutdown()
        srv.server_close()


def test_window_aggregation_in_metrics(hub):
    t = time.time()
    for i in range(5):
        hub.ingest({"node": "node-a", "samples": [sample("gpu0", 90 + i, t + i * 0.1, mem=(500, 1000))]}, t_recv=t + i * 0.1)
    m = hub.metrics()
    assert 'okestro_viz_window_accel_util_avg{device="node-a/gpu0"} 92.0' in m
    assert 'okestro_viz_window_mem_used_pct_last{device="node-a/gpu0"} 50.0' in m
    assert 'okestro_viz_window_accel_util_collected{device="node-b/gpu1"} 0' in m     # 보고가 없는 장치는 수집 안 됨
    assert 'okestro_viz_window_node_state{device="node-a/gpu0",state="overloaded"} 1' in m


def test_alert_rules_from_config(sim_cluster, tmp_path):
    cfg = {"window_s": 30, "eval_s": 0.5, "rules": [
        {"name": "hot", "metric": "accel_util", "op": ">=", "threshold": 90, "for_sec": 0, "severity": "critical", "_설명": "x"}]}
    h = collector.Hub(log_path=str(tmp_path / "ev.jsonl"), alert_cfg=cfg)
    assert h.eval_s == 0.5 and h.telemetry.window == 30
    t = time.time()
    h.ingest({"node": "node-b", "samples": [sample("gpu0", 99, t)]}, t_recv=t)
    new = h.evaluate_alerts(now=t)
    assert [(a["state"], a["node"]) for a in new] == [("firing", "node-b/gpu0")]
    assert h.evaluate_alerts(now=t + 0.5) == []                       # 이어지는 동안은 새 이력 없음
    h.ingest({"node": "node-b", "samples": [sample("gpu0", 5, t + 1)]}, t_recv=t + 1)
    assert [a["state"] for a in h.evaluate_alerts(now=t + 1)] == ["resolved"]
    out = h.alerts()
    assert out["active"] == [] and [a["state"] for a in out["history"]] == ["firing", "resolved"]
    evs = [json.loads(x) for x in (tmp_path / "ev.jsonl").read_text(encoding="utf-8").splitlines()]
    assert [e["state"] for e in evs if e["ev"] == "alert"] == ["firing", "resolved"]


def test_shipped_alert_config_and_validation():
    rules = collector.telemetry.rules_from_config(collector.load_alert_config()["rules"])
    assert {r.name for r in rules} == {"accel_saturated", "accel_memory_high"}
    with pytest.raises(ValueError):
        collector.telemetry.rules_from_config([{"name": "a", "metric": "m", "op": ">", "threshold": 1, "colour": "red"}])
    with pytest.raises(ValueError):
        collector.telemetry.rules_from_config([{"name": "a", "metric": "m", "op": ">", "threshold": 1}] * 2)


@pytest.mark.parametrize("rule, msg", [
    ({"name": "a", "metric": "accel_util", "op": ">"}, "missing keys ['threshold']"),
    ({"name": "a", "metric": "rdma_tx_mbps", "op": ">", "threshold": 1}, "unknown metric 'rdma_tx_mbps'"),
    ({"name": "a", "metric": "accel_util", "op": ">", "threshold": "90"}, "threshold must be a finite number"),
])
def test_alert_config_rejected_at_start(tmp_path, rule, msg):
    """수집기가 집계하지 않는 지표나 잘못된 임계값을 쓰는 규칙은 수집기 시작 시 거부한다(평가 중 조용히 무시되지 않게)."""
    with pytest.raises(ValueError, match=re.escape(msg)):
        collector.Hub(log_path=str(tmp_path / "ev.jsonl"), alert_cfg={"rules": [rule]})


def test_rules_from_config_metrics_optional():
    rule = {"name": "a", "metric": "queue_depth", "op": ">", "threshold": 3}
    assert collector.telemetry.rules_from_config([rule])[0].metric == "queue_depth"      # 지표 목록을 주지 않으면 검사하지 않는다
    with pytest.raises(ValueError, match="unknown metric"):
        collector.telemetry.rules_from_config([rule], metrics=collector.ALERT_METRICS)
