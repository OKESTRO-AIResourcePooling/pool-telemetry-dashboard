# SPDX-License-Identifier: LGPL-3.0-or-later
# Copyright (C) 2025-2026 OKESTRO AGI Co., Ltd. (오케스트로 AGI 주식회사)
import json
import urllib.error
import urllib.request

import pytest

from okestro_viz import agent as agent_mod
from conftest import serve


def get(url):
    with urllib.request.urlopen(url, timeout=5) as r:
        body = r.read().decode("utf-8")
        return json.loads(body) if r.headers.get_content_type() == "application/json" else body


def post(url, body):
    req = urllib.request.Request(url, json.dumps(body).encode(), {"Content-Type": "application/json"}, method="POST")
    with urllib.request.urlopen(req, timeout=10) as r:
        return json.loads(r.read())


@pytest.fixture
def running(sim_cluster):
    a = agent_mod.Agent("node-a")
    port = sim_cluster["nodes"][0]["port"]
    srv = serve(agent_mod.handler(a), port)
    yield a, f"http://127.0.0.1:{port}"
    srv.shutdown()
    srv.server_close()


def test_collect_and_metrics(sim_cluster):
    a = agent_mod.Agent("node-a")
    assert a.simulated and a.sample_ms == 100
    s = a.collect(now=123.0)
    assert [x["device"] for x in s] == ["gpu0", "npu0"] and all(x["t_sample"] == 123.0 for x in s)
    assert s[0]["mem_total_mib"] == 97887 and s[1]["kind"] == "NPU"
    m = a.metrics()
    assert 'okestro_accel_utilization_percent{node="node-a",device="npu0",kind="NPU",model="NPU A"}' in m
    assert "okestro_accel_memory_total_bytes" in m
    assert a.step() is False                       # 수집기가 없으면 보내기 실패를 알리고 계속 간다


def test_http_endpoints(running):
    a, url = running
    info = get(url + "/info")
    assert info["component"] == "okestro-node-agent" and info["node"] == "node-a" and len(info["devices"]) == 2
    assert "t" in get(url + "/time")
    a.collect()
    assert len(get(url + "/devices")["samples"]) == 2
    assert "okestro_accel_jobs" in get(url + "/metrics")


def test_load_control_on_virtual_devices(running):
    a, url = running
    r = post(url + "/load/prepare", {})
    assert all(v["ready"] for v in r["devices"].values())
    r = post(url + "/load/set", {"levels": {"gpu0": "full", "npu0": "light"}})
    assert r["events"]["gpu0"]["level"] == "full" and r["events"]["gpu0"]["t"] > 0
    assert a.sources["gpu0"].sim.level_name == "full"
    assert a.collect()[0]["jobs"] == ["viz-load-gpu0 (가상 부하)"]
    with pytest.raises(urllib.error.HTTPError) as e:
        post(url + "/load/set", {"levels": {"gpu0": "max"}})
    assert e.value.code == 400
    post(url + "/load/release", {})
    assert a.sources["gpu0"].sim.level_name == "off" and a.collect()[0]["jobs"] == []
