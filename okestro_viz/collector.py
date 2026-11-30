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
  GET  /metrics          Prometheus 형식 지표 (이력 저장·Grafana 연동용)
상태 전이와 반영 확인은 logs/collector-events.jsonl 에도 남긴다.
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

from . import VERSION, conf

COLLECTOR = "okestro-viz"

HERE = os.path.dirname(os.path.abspath(__file__))


def log(*a):
    print(time.strftime("%Y-%m-%d %H:%M:%S"), *a, flush=True)


class Hub:
    def __init__(self, cfg=None, vcfg=None, log_path=None):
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
        return "\n".join(L) + "\n"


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


def main():
    hub = Hub()
    c = hub.cfg["collector"]
    srv = ThreadingHTTPServer((c.get("bind", "0.0.0.0"), int(c["port"])), handler(hub, page_for(hub)))
    srv.daemon_threads = True
    log(f"[시작] {COLLECTOR} v{VERSION} · 대시보드 {c.get('url')} (수신 {c.get('bind', '0.0.0.0')}:{c['port']}) · 대상 장치 {len(hub.devices)}개"
        + (" · 리허설(가상 장치)" if conf.simulated(hub.cfg) else ""))
    try:
        srv.serve_forever()
    except KeyboardInterrupt:
        log("[종료]")


if __name__ == "__main__":
    sys.exit(main())
