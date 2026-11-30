# SPDX-License-Identifier: AGPL-3.0-or-later
# Copyright (C) 2025-2026 OKESTRO AGI Co., Ltd. (오케스트로 AGI 주식회사)
"""노드 에이전트: AI반도체 노드에서 장치 상태를 짧은 주기로 수집해 관리 서버의 수집기로 바로 보낸다.

  python3 -m okestro_viz.agent --node <노드 이름>

- 수집 주기는 conf의 sample_ms(기본 500ms). 표본마다 수집기 /api/ingest 로 보낸다(밀어 보내기).
- /metrics 에 Prometheus 형식으로도 내보낸다(이력 저장·Grafana 연동용, 실시간 경로와 별개).
- /load/* : 시험용 부하 작업 제어(부하 작업 준비·수준 변경·해제). 상태 변화가 장치에 실제로 적용된 시각을 돌려준다.
- /time, /info, /devices : 시계 비교, 에이전트 정보, 최근 표본.
네트워크 서비스로 동작하는 구성 요소라 AGPL-3.0-or-later 를 따른다.
"""
import argparse
import http.client
import json
import socket
import subprocess
import sys
import threading
import time
import urllib.parse
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from . import VERSION, conf, sources

AGENT = "okestro-node-agent"

LEVELS = ("off", "light", "full")


def log(*a):
    print(time.strftime("%Y-%m-%d %H:%M:%S"), *a, flush=True)


class Pusher:
    """수집기로 표본을 보낸다 (연결을 계속 쓰고, 끊기면 다시 연다)."""
    def __init__(self, url):
        u = urllib.parse.urlparse(url)
        self.host, self.port = u.hostname, u.port or 80
        self.conn, self.fail_since, self.last_err_log = None, None, 0

    def post(self, body):
        data = json.dumps(body, ensure_ascii=False).encode("utf-8")
        for attempt in (1, 2):
            try:
                if self.conn is None:
                    self.conn = http.client.HTTPConnection(self.host, self.port, timeout=2)
                self.conn.request("POST", "/api/ingest", data, {"Content-Type": "application/json"})
                r = self.conn.getresponse()
                r.read()
                if self.fail_since:
                    log(f"[수집기 연결 복구] {time.time() - self.fail_since:.0f}초 만에 다시 연결")
                self.fail_since = None
                return True
            except (OSError, http.client.HTTPException) as e:
                if self.conn:
                    self.conn.close()
                self.conn = None
                if attempt == 2:
                    now = time.time()
                    self.fail_since = self.fail_since or now
                    if now - self.last_err_log > 30:
                        self.last_err_log = now
                        log(f"[수집기 연결 실패] {self.host}:{self.port}: {e}")
        return False


class LoadWorker:
    """시험용 부하 작업 1개 (장치 1개). 실제 장치는 tools/accel_load.py 같은 작업 프로세스를 미리 띄워 두고 표준 입력으로 수준을 바꾼다.

    프로토콜: 시작하면 'READY' 한 줄을 낸다. 'off'·'light'·'full'을 받으면 그 수준이 장치에 적용된 직후 'LEVEL <수준> <유닉스 시각>'을 낸다.
    'quit'을 받으면 끝낸다. 작업 프로세스를 미리 띄워 두므로 초기화 시간은 측정에 들어가지 않는다.
    """
    def __init__(self, node, dev, src):
        self.node, self.dev, self.src = node, dev, src
        self.proc = None
        self.sim = getattr(src, "sim", None)
        self.name = f"viz-load-{dev['id']}"

    def prepare(self, timeout):
        if self.sim is not None:
            self.src.job = self.name + " (가상 부하)"
            self.sim.set_level("off")
            return {"ready": True, "worker": "가상 부하"}
        if self.proc and self.proc.poll() is None:
            return {"ready": True, "worker": f"pid {self.proc.pid}"}
        cmd = self.dev.get("load", {}).get("cmd")
        if not cmd:
            return {"ready": False, "error": "conf에 부하 작업 명령(load.cmd)이 없음"}
        cmd = [c.replace("{root}", conf.ROOT) for c in cmd]
        try:
            self.proc = subprocess.Popen(cmd, cwd=conf.ROOT, stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, text=True, bufsize=1)
        except OSError as e:
            return {"ready": False, "error": str(e)}
        line = self._readline(timeout)
        if line != "READY":
            self.release()
            return {"ready": False, "error": f"부하 작업이 준비되지 않음 ({line or '응답 없음'})"}
        return {"ready": True, "worker": f"pid {self.proc.pid}"}

    def _readline(self, timeout):
        box = []
        t = threading.Thread(target=lambda: box.append(self.proc.stdout.readline().strip()), daemon=True)
        t.start()
        t.join(timeout)
        return box[0] if box else None

    def set(self, level):
        if self.sim is not None:
            return {"level": level, "t": self.sim.set_level(level)}
        if not self.proc or self.proc.poll() is not None:
            return {"level": level, "t": None, "error": "부하 작업이 준비되지 않음"}
        self.proc.stdin.write(level + "\n")
        self.proc.stdin.flush()
        line = self._readline(10) or ""
        p = line.split()
        if len(p) == 3 and p[0] == "LEVEL" and p[1] == level:
            return {"level": level, "t": float(p[2])}
        return {"level": level, "t": None, "error": f"응답 오류: {line or '없음'}"}

    def release(self):
        if self.sim is not None:
            self.sim.set_level("off")
            self.src.job = None
            return
        if self.proc and self.proc.poll() is None:
            try:
                self.proc.stdin.write("quit\n")
                self.proc.stdin.flush()
                self.proc.wait(timeout=5)
            except (OSError, subprocess.TimeoutExpired):
                self.proc.kill()
        self.proc = None


class Agent:
    def __init__(self, node_name, cfg=None):
        self.cfg = cfg or conf.cluster()
        self.node = conf.node(self.cfg, node_name)
        self.sample_ms = int(self.node.get("sample_ms", self.cfg.get("sample_ms", 500)))
        params = conf.rehearsal() if conf.simulated(self.cfg) else None
        self.sources = sources.build(self.node, self.sample_ms, params)
        self.devs = {d["id"]: d for d in self.node["devices"]}
        self.workers = {i: LoadWorker(self.node, d, self.sources[i]) for i, d in self.devs.items()}
        self.simulated = any(d["source"]["type"] == "sim" for d in self.node["devices"])
        self.latest, self.lock = [], threading.Lock()
        self.pusher = Pusher(self.cfg["collector"]["url"])
        self.started = time.time()
        self.pushed = 0

    def info(self):
        return {"component": AGENT, "version": VERSION, "node": self.node["name"], "label": self.node.get("label", ""), "host": socket.gethostname(),
                "sample_ms": self.sample_ms, "simulated": self.simulated, "time": time.time(), "uptime_s": round(time.time() - self.started, 1),
                "collector": self.cfg["collector"]["url"], "pushed": self.pushed,
                "devices": [{"id": i, "kind": d["kind"], "model": d["model"], "source": d["source"]["type"], "load": self.workers[i].proc is not None or bool(getattr(self.sources[i], "job", None))}
                            for i, d in self.devs.items()]}

    def collect(self, now=None):
        """장치마다 한 번씩 읽어 표본 목록을 만든다 (수집 하나가 실패해도 나머지는 낸다)."""
        now = time.time() if now is None else now
        samples = []
        for i, src in self.sources.items():
            try:
                v = src.read()
            except Exception as e:
                v = {"util": None, "error": str(e)[:200]}
            d = self.devs[i]
            samples.append(dict(v, device=i, kind=d["kind"], model=d["model"], t_sample=now))
        with self.lock:
            self.latest = samples
        return samples

    def payload(self, samples):
        return {"node": self.node["name"], "label": self.node.get("label", ""), "agent": VERSION, "sample_ms": self.sample_ms,
                "simulated": self.simulated, "t_send": time.time(), "samples": samples}

    def step(self):
        """한 주기: 수집 → 수집기로 바로 보냄."""
        ok = self.pusher.post(self.payload(self.collect()))
        if ok:
            self.pushed += 1
        return ok

    def loop(self):
        period = self.sample_ms / 1000.0
        nxt = time.time()
        while True:
            self.step()
            nxt += period
            if nxt < time.time():                     # 밀렸으면 다음 주기부터 다시 맞춘다
                nxt = time.time() + period
            time.sleep(max(0.0, nxt - time.time()))

    def metrics(self):
        with self.lock:
            s = list(self.latest)
        L = ["# HELP okestro_accel_utilization_percent AI반도체 사용률(%)", "# TYPE okestro_accel_utilization_percent gauge"]
        for v in s:
            lb = f'node="{self.node["name"]}",device="{v["device"]}",kind="{v["kind"]}",model="{v["model"]}"'
            if v.get("util") is not None:
                L.append(f"okestro_accel_utilization_percent{{{lb}}} {v['util']}")
            if v.get("mem_used_mib") is not None:
                L.append(f"okestro_accel_memory_used_bytes{{{lb}}} {int(v['mem_used_mib']) * 2**20}")
            if v.get("mem_total_mib") is not None:
                L.append(f"okestro_accel_memory_total_bytes{{{lb}}} {int(v['mem_total_mib']) * 2**20}")
            L.append(f"okestro_accel_jobs{{{lb}}} {len(v.get('jobs') or [])}")
        return "\n".join(L) + "\n"


def handler(agent):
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
            self.end_headers()
            self.wfile.write(body)

        def _body(self):
            n = int(self.headers.get("Content-Length") or 0)
            return json.loads(self.rfile.read(n) or b"{}") if n else {}

        def do_GET(self):
            p = self.path.split("?")[0]
            if p == "/time":
                return self._send(200, {"t": time.time()})
            if p == "/info":
                return self._send(200, agent.info())
            if p == "/devices":
                with agent.lock:
                    return self._send(200, {"node": agent.node["name"], "samples": agent.latest})
            if p == "/metrics":
                return self._send(200, agent.metrics(), "text/plain; version=0.0.4; charset=utf-8")
            return self._send(404, {"error": "없음"})

        def do_POST(self):
            p = self.path.split("?")[0]
            b = self._body()
            ids = b.get("devices") or list(agent.workers)
            if p == "/load/prepare":
                res = {i: agent.workers[i].prepare(float(b.get("timeout_s", 120))) for i in ids if i in agent.workers}
                return self._send(200, {"node": agent.node["name"], "devices": res})
            if p == "/load/set":
                levels = b.get("levels", {})
                bad = [f"{i}={v}" for i, v in levels.items() if i not in agent.workers or v not in LEVELS]
                if bad:
                    return self._send(400, {"error": "잘못된 요청: " + ", ".join(bad)})
                out, ths = {}, []
                for i, v in levels.items():            # 여러 장치를 동시에 바꾼다
                    t = threading.Thread(target=lambda i=i, v=v: out.__setitem__(i, agent.workers[i].set(v)))
                    t.start()
                    ths.append(t)
                for t in ths:
                    t.join()
                return self._send(200, {"node": agent.node["name"], "events": out})
            if p == "/load/release":
                for i in ids:
                    if i in agent.workers:
                        agent.workers[i].release()
                return self._send(200, {"node": agent.node["name"], "released": ids})
            return self._send(404, {"error": "없음"})
    return H


def main(argv=None):
    ap = argparse.ArgumentParser(prog="okestro_viz.agent")
    ap.add_argument("--node", required=True)
    args = ap.parse_args(argv)
    agent = Agent(args.node)
    bind = agent.node.get("bind", "0.0.0.0")
    port = int(agent.node["port"])
    srv = ThreadingHTTPServer((bind, port), handler(agent))
    srv.daemon_threads = True
    threading.Thread(target=agent.loop, daemon=True).start()
    kinds = ", ".join(f"{d['id']}({d['kind']} {d['model']}, {d['source']['type']})" for d in agent.node["devices"])
    log(f"[시작] {AGENT} v{VERSION} · 노드 {agent.node['name']} · {bind}:{port} · 수집 주기 {agent.sample_ms}ms · 장치 {kinds} · 수집기 {agent.cfg['collector']['url']}"
        + (" · 리허설(가상 장치)" if agent.simulated else ""))
    try:
        srv.serve_forever()
    except KeyboardInterrupt:
        for w in agent.workers.values():
            w.release()
        log("[종료]")


if __name__ == "__main__":
    sys.exit(main())
