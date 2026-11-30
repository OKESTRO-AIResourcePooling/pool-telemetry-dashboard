# SPDX-License-Identifier: LGPL-3.0-or-later
# Copyright (C) 2025-2026 OKESTRO AGI Co., Ltd. (오케스트로 AGI 주식회사)
"""리허설 경로 전체: 가상 장치 노드 에이전트 2개 → 수집기 → (화면 대신) 헤드리스 대시보드 클라이언트 → 시험 도구.

헤드리스 클라이언트는 대시보드 화면과 같은 규칙으로 동작한다: 스트림의 각 갱신에서 상태가 바뀐 장치를 골라
반영 확인(/api/ack)을 보내고, 2초마다(여기서는 0.3초) 접속 유지 신호에 화면 표시 중임을 알린다.
"""
import json
import threading
import time
import urllib.request

from okestro_viz import agent as agent_mod
from okestro_viz import collector
from viz_test import cli
from conftest import serve


def post(url, body):
    req = urllib.request.Request(url, json.dumps(body).encode(), {"Content-Type": "application/json"}, method="POST")
    urllib.request.urlopen(req, timeout=5).read()


class HeadlessDashboard:
    def __init__(self, base, client="headless"):
        self.base, self.client, self.shown, self.stop = base, client, {}, False

    def start(self):
        threading.Thread(target=self._stream, daemon=True).start()
        threading.Thread(target=self._hello, daemon=True).start()

    def _hello(self):
        while not self.stop:
            post(self.base + "/api/hello", {"client": self.client, "visible": True, "rendering": True, "on_screen": True})
            time.sleep(0.3)

    def _stream(self):
        resp = urllib.request.urlopen(f"{self.base}/api/stream?client={self.client}", timeout=30)
        for raw in resp:
            if self.stop:
                return
            line = raw.decode("utf-8").strip()
            if not line.startswith("data: "):
                continue
            m = json.loads(line[6:])
            changed = []
            for d in m["devices"]:
                st = d["state"] if d.get("t_recv") and m["t"] - d["t_recv"] <= 3 else "unknown"
                if self.shown.get(d["id"]) != st:
                    self.shown[d["id"]] = st
                    changed.append({"d": d["id"], "s": st, "u": d.get("util")})
            if changed:
                post(self.base + "/api/ack", {"client": self.client, "seq": m["seq"], "shown": changed, "t_client": time.time()})


def test_rehearsal_end_to_end(sim_cluster, tmp_path, monkeypatch):
    plan = {"target": {"off": "idle", "light": "normal", "full": "overload"},
            "rounds": [{"title": "단일 장치", "steps": [{"node-a/gpu0": "full"}, {"node-a/gpu0": "off"}]},
                       {"title": "동시", "steps": [{"*": "light"}, {"*": "off"}]}]}
    vz = json.load(open(cli.conf.path("conf/viz.json"), encoding="utf-8"))
    vz.update(dwell_s=0.1, step_timeout_s=8)
    (tmp_path / "plan.json").write_text(json.dumps(plan), encoding="utf-8")
    (tmp_path / "viz.json").write_text(json.dumps(vz, ensure_ascii=False), encoding="utf-8")
    monkeypatch.setenv("VIZ_PLAN", str(tmp_path / "plan.json"))
    monkeypatch.setenv("VIZ_CONF", str(tmp_path / "viz.json"))
    monkeypatch.setattr(cli, "RESULTS", str(tmp_path / "results"))

    servers = []
    hub = collector.Hub(log_path=str(tmp_path / "events.jsonl"))
    servers.append(serve(collector.handler(hub, collector.page_for(hub)), sim_cluster["collector"]["port"]))
    for n in sim_cluster["nodes"]:
        a = agent_mod.Agent(n["name"])
        servers.append(serve(agent_mod.handler(a), n["port"]))
        threading.Thread(target=a.loop, daemon=True).start()
    dash = HeadlessDashboard(sim_cluster["collector"]["url"])
    try:
        dash.start()
        time.sleep(0.8)
        assert cli.check(None) == 0
        assert cli.run(None) == 0
        assert cli.report(None) == 0
        rep = json.loads((tmp_path / "results" / "report.json").read_text(encoding="utf-8"))
        assert rep["total"] == 1 + 1 + 4 + 4 and rep["missing"] == 0
        assert rep["verdict"] is True and 0 < rep["max"] < 5.0
        assert set(rep["parts_mean"]) == {"collect", "deliver", "display"}
        assert rep["simulated"] is True
    finally:
        dash.stop = True
        for s in servers:
            s.shutdown()
            s.server_close()
