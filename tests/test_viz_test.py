# SPDX-License-Identifier: LGPL-3.0-or-later
# Copyright (C) 2025-2026 OKESTRO AGI Co., Ltd. (오케스트로 AGI 주식회사)
import json
import types

import pytest

from okestro_viz import agent as agent_mod
from okestro_viz import collector
from viz_test import cli
from viz_test.tables import pad, table, width
from conftest import serve


def test_tables_handle_korean_width():
    assert width("유휴") == 4 and pad("유휴", 6) == "유휴  " and pad("ab", 4, right=True) == "  ab"
    t = table(["장치", "상태"], [["gpu0", "과부하"]]).splitlines()
    assert len({width(x) for x in t}) == 1                    # 한글이 섞여도 줄 폭이 같다


def test_expand_plan_and_change_count(sim_cluster):
    E = cli.Env()
    assert cli.expand(E, {"*": "full"}) == {d: "full" for d in ["node-a/gpu0", "node-a/npu0", "node-b/gpu0", "node-b/gpu1"]}
    assert cli.expand(E, {"node-a/gpu0": "off"}) == {"node-a/gpu0": "off"}
    # 출하 계획(7묶음)은 상태 변화 36회 (단일 8 + 동시 28)
    cur = {d: "idle" for d in ["pool-gpu-npu-01/gpu0", "pool-gpu-npu-01/npu0", "pool-gpu-01/gpu0", "pool-gpu-01/gpu1"]}
    plan = json.load(open(cli.conf.path("conf/plan.json"), encoding="utf-8"))
    n = 0
    for r in plan["rounds"]:
        for s in r["steps"]:
            for key, lv in s.items():
                for i in (list(cur) if key == "*" else [key]):
                    if plan["target"][lv] != cur[i]:
                        n += 1
                        cur[i] = plan["target"][lv]
    assert len(plan["rounds"]) == 7 and n == 36


def test_pct():
    assert cli.pct([], 0.5) is None
    assert cli.pct([1, 2, 3, 4], 0.5) == 2.5
    assert cli.pct([5], 0.95) == 5


def test_clock_offset_against_agent(sim_cluster):
    a = agent_mod.Agent("node-a")
    srv = serve(agent_mod.handler(a), sim_cluster["nodes"][0]["port"])
    try:
        off, rtt = cli.clock(sim_cluster["nodes"][0]["agent"], k=3)
        assert abs(off) < 0.05 and 0 <= rtt < 1
    finally:
        srv.shutdown()
        srv.server_close()


def test_wait_display_measures_parts(sim_cluster, tmp_path):
    hub = collector.Hub(log_path=str(tmp_path / "ev.jsonl"))
    srv = serve(collector.handler(hub, "<html></html>"), sim_cluster["collector"]["port"])
    try:
        E = types.SimpleNamespace(curl=sim_cluster["collector"]["url"])
        t0 = 1000.0
        # 노드 시계가 관리 서버보다 0.2초 빠르다: 표본 시각(노드 시계) 1000.9 = 관리 서버 1000.7
        hub.ingest({"node": "node-a", "samples": [{"device": "gpu0", "util": 98, "t_sample": 1000.9}]}, t_recv=1000.75)
        hub.ack({"client": "c", "seq": hub.seq, "shown": [{"d": "node-a/gpu0", "s": "overload"}]}, t_recv=1000.80)
        ch = [{"device": "node-a/gpu0", "to": "overload", "t0": t0, "offset": 0.2}]
        cli.wait_display(E, ch, since=t0, timeout=2)
        c = ch[0]
        assert c["latency"] == pytest.approx(0.8)
        assert c["parts"] == {"collect": pytest.approx(0.7), "deliver": pytest.approx(0.05), "display": pytest.approx(0.05)}
        assert c["client"] == "c"
        miss = [{"device": "node-a/npu0", "to": "overload", "t0": t0, "offset": 0.0}]
        cli.wait_display(E, miss, since=t0, timeout=0.3)
        assert "latency" not in miss[0]
    finally:
        srv.shutdown()
        srv.server_close()


def run_json(latencies):
    res = []
    for i, lat in enumerate(latencies, 1):
        res.append({"no": i, "round": 1, "step": i, "device": "node-a/gpu0", "from": "idle", "to": "overload", "simultaneous": False,
                    "latency": lat, "parts": None if lat is None else {"collect": lat - 0.1, "deliver": 0.05, "display": 0.05}})
    return {"time": "t", "simulated": True, "results": res}


@pytest.mark.parametrize("lat,verdict", [([1.2, 1.49, 0.9], True), ([1.0, 5.01], False), ([1.0, None], False)])
def test_report_verdict(sim_cluster, tmp_path, monkeypatch, capsys, lat, verdict):
    monkeypatch.setattr(cli, "RESULTS", str(tmp_path))
    (tmp_path / "run.json").write_text(json.dumps(run_json(lat)), encoding="utf-8")
    assert cli.report(None) == 0
    rep = json.loads((tmp_path / "report.json").read_text(encoding="utf-8"))
    assert rep["verdict"] is verdict and rep["criterion_s"] == 5.0
    assert rep["missing"] == sum(1 for x in lat if x is None)
    assert ("충족" if verdict else "미충족") in capsys.readouterr().out


def test_report_without_run(sim_cluster, tmp_path, monkeypatch):
    monkeypatch.setattr(cli, "RESULTS", str(tmp_path))
    assert cli.report(None) == 2
