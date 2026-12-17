# SPDX-License-Identifier: AGPL-3.0-or-later
# Copyright (C) 2025-2026 OKESTRO AGI Co., Ltd. (오케스트로 AGI 주식회사)
"""수집기·대시보드 (관리 서버): 노드 에이전트가 보낸 장치 상태를 판정해 대시보드로 즉시 밀어 보낸다.

  python3 -m okestro_viz.collector

  GET  /                 자원 상태 시각화 대시보드 (웹 브라우저)
  GET  /api/stream       대시보드 갱신 스트림 (Server-Sent Events, 표본이 들어올 때마다 즉시 전송)
  POST /api/ingest       노드 에이전트 → 수집기 (장치 표본)
  POST /api/ack          대시보드 → 수집기: 상태 변화를 화면에 그린 직후 보내는 반영 확인
  POST /api/hello        대시보드 → 수집기: 접속 유지 신호 (화면 표시 여부, 표시 중인 장치 수)
  GET  /api/state        지금 상태 (장치·노드·대시보드 접속)
  GET  /api/log?since=t  상태 전이·반영 확인 기록 (시각 t 이후)
  GET  /api/time         수집기 시각
  GET  /api/alerts       알림: 지금 활성인 알림과 최근 발생·해소 이력 (conf/alerts.json 규칙)
  GET  /metrics          Prometheus 형식 지표 (이력 저장·Grafana 연동용, 장치별 시간 창 집계·알림 포함)
상태 전이와 반영 확인은 logs/collector-events.jsonl 에도 남긴다.
표본은 장치별 텔레메트리 시간 창 집계(telemetry)에도 들어가고, 알림 규칙은 실시간 표시 경로와 별도의 주기(eval_s)로 평가한다.
네트워크 서비스로 동작하는 구성 요소라 AGPL-3.0-or-later 를 따른다(dashboard.html 포함).
"""
import collections
import json
import os
import queue
import socket
import sys
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlparse

from . import VERSION, conf, telemetry

COLLECTOR = "okestro-viz"

HERE = os.path.dirname(os.path.abspath(__file__))

ALERT_METRICS = ("accel_util", "mem_used_pct")   # 장치별 시간 창으로 집계하고 알림 규칙에 쓸 수 있는 지표


def log(*a):
    print(time.strftime("%Y-%m-%d %H:%M:%S"), *a, flush=True)


class Hub:
    def __init__(self, cfg=None, vcfg=None, log_path=None, alert_cfg=None):
        self.cfg, self.vcfg = cfg or conf.cluster(), vcfg or conf.viz()
        self.rules = self.vcfg["states"]
        self.lock = threading.Lock()
        self.seq = 0
        self.devices = collections.OrderedDict()
        for n in self.cfg["nodes"]:                      # conf에 있는 장치는 데이터가 오기 전부터 화면에 자리를 잡는다
            for d in n["devices"]:
                did = conf.device_id(n["name"], d["id"])
                self.devices[did] = {"id": did, "node": n["name"], "label": n.get("label", ""), "device": d["id"], "kind": d["kind"], "model": d["model"],
                                     "util": None, "mem_used_mib": None, "mem_total_mib": None, "jobs": [], "state": "unknown", "since": None,
                                     "t_sample": None, "t_recv": None, "error": None}
        self.nodes = {n["name"]: {"name": n["name"], "label": n.get("label", ""), "t_recv": None, "sample_ms": None, "simulated": None, "agent": None} for n in self.cfg["nodes"]}
        self.transitions = collections.deque(maxlen=20000)
        self.acks = collections.deque(maxlen=50000)
        self.clients = {}
        self.subs = {}
        log_path = log_path or conf.path("logs/collector-events.jsonl")
        os.makedirs(os.path.dirname(os.path.abspath(log_path)), exist_ok=True)
        self.evlog = open(log_path, "a", encoding="utf-8")
        self.started = time.time()
        acfg = alert_cfg if alert_cfg is not None else load_alert_config()
        self.eval_s = float(acfg.get("eval_s", 1.0))
        self.alert_rules = telemetry.rules_from_config(acfg.get("rules", []), metrics=ALERT_METRICS)
        self.tlock = threading.Lock()                    # 집계·알림은 표시 경로(self.lock)와 따로 잠근다
        self.telemetry = telemetry.TelemetryAggregator(window_sec=float(acfg.get("window_s", 60)), expected_metrics=ALERT_METRICS,
                                                       nodes=list(self.devices))

    def _write(self, rec):
        self.evlog.write(json.dumps(rec, ensure_ascii=False) + "\n")
        self.evlog.flush()

    def snapshot(self, seq=None, t=None):
        return {"seq": self.seq if seq is None else seq, "t": t or time.time(), "devices": list(self.devices.values()), "nodes": list(self.nodes.values())}

    def ingest(self, b, t_recv):
        with self.lock:
            new_seq = self.seq + 1
            node = b.get("node")
            if node in self.nodes:
                self.nodes[node].update(t_recv=t_recv, sample_ms=b.get("sample_ms"), simulated=b.get("simulated"), agent=b.get("agent"), t_send=b.get("t_send"))
            for s in b.get("samples", []):
                did = conf.device_id(node, s["device"])
                d = self.devices.get(did)
                if d is None:                            # conf에 없는 장치도 표시는 한다
                    d = self.devices[did] = {"id": did, "node": node, "label": b.get("label", ""), "device": s["device"], "kind": s.get("kind"), "model": s.get("model"), "state": "unknown", "since": None}
                st = conf.state_of(s.get("util"), s.get("mem_used_mib"), s.get("mem_total_mib"), self.rules)
                prev = d.get("state")
                d.update(util=s.get("util"), mem_used_mib=s.get("mem_used_mib"), mem_total_mib=s.get("mem_total_mib"), jobs=s.get("jobs") or [],
                         t_sample=s.get("t_sample"), t_recv=t_recv, error=s.get("error"))
                if st != prev:
                    d["state"], d["since"] = st, t_recv
                    tr = {"ev": "transition", "device": did, "from": prev, "to": st, "util": s.get("util"), "t_sample": s.get("t_sample"), "t_recv": t_recv, "seq": new_seq}
                    self.transitions.append(tr)
                    self._write(tr)
            self.seq = new_seq
            msg = json.dumps(self.snapshot(new_seq, time.time()), ensure_ascii=False)
            subs = list(self.subs.items())
        for q, _cid in subs:
            try:
                q.put_nowait(msg)
            except queue.Full:
                pass
        self._telemetry_ingest(node, b.get("samples", []), t_recv)

    def _telemetry_ingest(self, node, samples, t_recv):
        """장치별 시간 창 집계에 넣는다 (대시보드로 보낸 뒤에 하므로 표시 경로를 늦추지 않는다)."""
        xs = []
        for s in samples:
            did = conf.device_id(node, s["device"])
            t = t_recv                                   # 노드 시계 오차와 무관하게 수집기 시계로 집계한다
            if s.get("util") is not None:
                xs.append(telemetry.Sample(did, "accel_util", float(s["util"]), t))
            if s.get("mem_used_mib") is not None and s.get("mem_total_mib"):
                xs.append(telemetry.Sample(did, "mem_used_pct", round(100.0 * s["mem_used_mib"] / s["mem_total_mib"], 2), t))
        with self.tlock:
            self.telemetry.ingest_many(xs)

    def evaluate_alerts(self, now=None):
        """알림 규칙 평가. 새로 발생하거나 해소된 알림은 이벤트 기록에도 남긴다."""
        with self.tlock:
            n0 = len(self.telemetry.alerts)
            self.telemetry.evaluate(self.alert_rules, now)
            new = self.telemetry.alerts[n0:]
            if len(self.telemetry.alerts) > 2000:          # 이력은 최근 1000건만 둔다 (전체는 이벤트 기록에 남는다)
                del self.telemetry.alerts[:-1000]
        if new:
            with self.lock:
                for a in new:
                    self._write(dict(a, ev="alert"))
                    log(f"[알림 {a['state']}] {a['severity']} {a['rule']} {a['node']} {a['metric']}={a['value']}")
        return new

    def alerts(self, limit=200):
        with self.tlock:
            return {"time": time.time(), "rules": [dict(r.__dict__) for r in self.alert_rules], "active": self.telemetry.active_alerts(),
                    "history": self.telemetry.alerts[-limit:]}

    def window_metrics(self, now=None):
        with self.tlock:
            agg = self.telemetry.aggregate(now)
            active = self.telemetry.active_alerts()
        r = self.vcfg["states"]
        return telemetry.render_prometheus(agg, prefix="okestro_viz_window", alerts=active, key_label="device",
                                           idle_below=r["idle_below"], overload_above=r["overload_at"])

    def ack(self, b, t_recv):
        cid = str(b.get("client") or "?")[:64]
        with self.lock:
            for it in b.get("shown", []):
                a = {"ev": "ack", "client": cid, "seq": b.get("seq"), "device": it.get("d"), "state": it.get("s"), "util": it.get("u"), "t_recv": t_recv, "t_client": b.get("t_client"), "first": bool(b.get("first"))}
                self.acks.append(a)
                self._write(a)
            c = self.clients.setdefault(cid, {"client": cid})
            c.update(t_last=t_recv, last_seq=b.get("seq"))

    def hello(self, b, t_recv, addr):
        cid = str(b.get("client") or "?")[:64]
        with self.lock:
            c = self.clients.setdefault(cid, {"client": cid})
            c.update({k: b.get(k) for k in ("on_screen", "visible", "rendering", "frame_ms", "shown", "fields", "last_seq", "embed")}, t_last=t_recv, addr=addr)

    def subscribe(self, q, cid):
        with self.lock:
            self.subs[q] = cid
            c = self.clients.setdefault(cid, {"client": cid})
            c["sse"] = c.get("sse", 0) + 1
            c.setdefault("t_last", time.time())

    def unsubscribe(self, q):
        with self.lock:
            cid = self.subs.pop(q, None)
            if cid and cid in self.clients:
                self.clients[cid]["sse"] = max(0, self.clients[cid].get("sse", 1) - 1)

    def state(self):
        now = time.time()
        alive = float(self.vcfg.get("client_alive_s", 5))
        with self.lock:
            clients = [dict(c, age_s=round(now - c.get("t_last", 0), 1), alive=c.get("sse", 0) > 0 and now - c.get("t_last", 0) <= alive) for c in self.clients.values()]
            return {"component": COLLECTOR, "version": VERSION, "host": socket.gethostname(), "time": now, "started": self.started, "seq": self.seq,
                    "url": self.cfg["collector"].get("url"), "port": self.cfg["collector"]["port"], "rules": self.rules, "labels": self.vcfg["labels"],
                    "devices": list(self.devices.values()), "nodes": list(self.nodes.values()), "clients": clients}

    def log_since(self, t):
        with self.lock:
            return {"time": time.time(), "transitions": [x for x in self.transitions if x["t_recv"] >= t], "acks": [x for x in self.acks if x["t_recv"] >= t]}

    def metrics(self):
        L = ["# HELP okestro_viz_device_state 대시보드에 표시하는 AI반도체 상태(해당 상태면 1)", "# TYPE okestro_viz_device_state gauge"]
        with self.lock:
            for d in self.devices.values():
                for s in conf.STATES:
                    L.append(f'okestro_viz_device_state{{device="{d["id"]}",kind="{d["kind"]}",state="{s}"}} {1 if d["state"] == s else 0}')
                if d.get("util") is not None:
                    L.append(f'okestro_viz_device_utilization_percent{{device="{d["id"]}",kind="{d["kind"]}"}} {d["util"]}')
            L.append(f"okestro_viz_dashboard_clients {sum(1 for c in self.clients.values() if c.get('sse'))}")
        return "\n".join(L) + "\n" + self.window_metrics()


def handler(hub, page):
    class H(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, *a):
            pass

        def _send(self, code, body, ctype="application/json; charset=utf-8"):
            if not isinstance(body, (bytes, str)):
                body = json.dumps(body, ensure_ascii=False)
            if isinstance(body, str):
                body = body.encode("utf-8")
            self.send_response(code)
            self.send_header("Content-Type", ctype)
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Cache-Control", "no-store")
            self.end_headers()
            self.wfile.write(body)

        def _body(self):
            n = int(self.headers.get("Content-Length") or 0)
            if not 0 < n <= 2 * 2**20:
                return {}
            try:
                return json.loads(self.rfile.read(n))
            except ValueError:
                return {}

        def do_GET(self):
            u = urlparse(self.path)
            q = {k: v[0] for k, v in parse_qs(u.query).items()}
            if u.path in ("/", "/index.html"):
                return self._send(200, page, "text/html; charset=utf-8")
            if u.path == "/api/stream":
                return self._stream(q.get("client") or "anon")
            if u.path == "/api/state":
                return self._send(200, hub.state())
            if u.path == "/api/log":
                return self._send(200, hub.log_since(float(q.get("since", 0))))
            if u.path == "/api/alerts":
                return self._send(200, hub.alerts())
            if u.path == "/api/time":
                return self._send(200, {"t": time.time()})
            if u.path == "/metrics":
                return self._send(200, hub.metrics(), "text/plain; version=0.0.4; charset=utf-8")
            return self._send(404, {"error": "없음"})

        def do_POST(self):
            t = time.time()
            p = urlparse(self.path).path
            b = self._body()
            if p == "/api/ingest":
                hub.ingest(b, t)
                return self._send(200, {"ok": True})
            if p == "/api/ack":
                hub.ack(b, t)
                return self._send(200, {"ok": True, "t": t})
            if p == "/api/hello":
                hub.hello(b, t, self.client_address[0])
                return self._send(200, {"ok": True, "t": t})
            return self._send(404, {"error": "없음"})

        def _stream(self, cid):
            q = queue.Queue(maxsize=200)
            self.send_response(200)
            self.send_header("Content-Type", "text/event-stream; charset=utf-8")
            self.send_header("Cache-Control", "no-store")
            self.send_header("Connection", "keep-alive")
            self.send_header("X-Accel-Buffering", "no")
            self.end_headers()
            with hub.lock:
                first = json.dumps(hub.snapshot(), ensure_ascii=False)
            hub.subscribe(q, cid[:64])
            try:
                self.wfile.write(f"retry: 1000\ndata: {first}\n\n".encode("utf-8"))
                self.wfile.flush()
                while True:
                    try:
                        msg = q.get(timeout=15)
                    except queue.Empty:
                        self.wfile.write(b": ping\n\n")
                        self.wfile.flush()
                        continue
                    while not q.empty():               # 밀린 갱신은 가장 최근 것만 보낸다
                        msg = q.get_nowait()
                    self.wfile.write(f"data: {msg}\n\n".encode("utf-8"))
                    self.wfile.flush()
            except (BrokenPipeError, ConnectionResetError, OSError):
                pass
            finally:
                hub.unsubscribe(q)
    return H


def page_for(hub):
    """대시보드 HTML에 판정 기준·표시 이름·제목을 넣는다."""
    cfg_js = json.dumps({"rules": hub.rules, "labels": hub.vcfg["labels"], "title": hub.vcfg.get("title", "AI반도체 클러스터 자원 상태"),
                         "simulated": conf.simulated(hub.cfg), "mgmt": hub.cfg.get("mgmt", {})}, ensure_ascii=False)
    with open(os.path.join(HERE, "dashboard.html"), encoding="utf-8") as f:
        return f.read().replace("/*{{CONFIG}}*/null", cfg_js).replace("{{VERSION}}", VERSION)


def load_alert_config():
    """conf/alerts.json (없으면 규칙 없음). VIZ_ALERTS 로 다른 파일을 쓸 수 있다."""
    p = os.environ.get("VIZ_ALERTS") or "conf/alerts.json"
    return conf.load_json(p) if os.path.exists(conf.path(p)) else {}


def alert_loop(hub):
    while True:
        time.sleep(hub.eval_s)
        try:
            hub.evaluate_alerts()
        except Exception as e:                           # 알림 평가가 실패해도 수집·표시는 계속한다
            log(f"[알림 평가 오류] {type(e).__name__}: {e}")


def main():
    hub = Hub()
    c = hub.cfg["collector"]
    srv = ThreadingHTTPServer((c.get("bind", "0.0.0.0"), int(c["port"])), handler(hub, page_for(hub)))
    srv.daemon_threads = True
    if hub.alert_rules:
        threading.Thread(target=alert_loop, args=(hub,), daemon=True).start()
    log(f"[시작] {COLLECTOR} v{VERSION} · 대시보드 {c.get('url')} (수신 {c.get('bind', '0.0.0.0')}:{c['port']}) · 대상 장치 {len(hub.devices)}개"
        + f" · 알림 규칙 {len(hub.alert_rules)}개"
        + (" · 리허설(가상 장치)" if conf.simulated(hub.cfg) else ""))
    try:
        srv.serve_forever()
    except KeyboardInterrupt:
        log("[종료]")


if __name__ == "__main__":
    sys.exit(main())
