# SPDX-License-Identifier: LGPL-3.0-or-later
# Copyright (C) 2025-2026 OKESTRO AGI Co., Ltd. (오케스트로 AGI 주식회사)
"""장치 상태 수집 방식.

  nvidia-smi : `nvidia-smi --query-gpu=... -lms <주기>`를 계속 띄워 두고 주기마다 나오는 줄을 읽는다(GPU).
               실행 중인 프로세스(작업 배치)는 `nvidia-smi --query-compute-apps`로 1초마다 읽는다.
  prometheus : 장치 벤더의 메트릭 익스포터(예: NVIDIA DCGM exporter, NPU 벤더 익스포터)에서 지표 하나를 읽는다.
  command    : 명령을 실행해 JSON 출력에서 값을 꺼낸다(NPU 벤더 CLI 등).
  sim        : 리허설용 가상 장치(simdev).
어느 방식이든 read()는 {"util": 0~100, "mem_used_mib", "mem_total_mib", "jobs": [...]} 를 돌려준다(못 읽으면 util None).
"""
import json
import re
import subprocess
import threading
import time
import urllib.request
import zlib

from .simdev import SimDevice


class NvidiaSmiHub:
    """노드의 GPU 전체를 nvidia-smi 프로세스 하나로 읽는다."""
    QUERY = "index,pci.bus_id,utilization.gpu,memory.used,memory.total"

    def __init__(self, sample_ms, binary="nvidia-smi"):
        self.sample_ms, self.bin = int(sample_ms), binary
        self.latest, self.apps, self.err = {}, {}, None
        self.lock = threading.Lock()
        self.started = False

    def start(self):
        if self.started:
            return
        self.started = True
        threading.Thread(target=self._stream, daemon=True).start()
        threading.Thread(target=self._apps, daemon=True).start()

    def _stream(self):
        while True:
            try:
                p = subprocess.Popen([self.bin, f"--query-gpu={self.QUERY}", "--format=csv,noheader,nounits", f"-lms={self.sample_ms}"],
                                     stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, bufsize=1)
                for line in p.stdout:
                    c = [x.strip() for x in line.split(",")]
                    if len(c) < 5 or not c[0].isdigit():
                        with self.lock:
                            self.err = line.strip()[:200]
                        continue
                    with self.lock:
                        self.latest[int(c[0])] = {"bus": c[1].lower(), "util": _num(c[2]), "mem_used_mib": _num(c[3]), "mem_total_mib": _num(c[4]), "t": time.time()}
                        self.err = None
                p.wait()
            except OSError as e:
                with self.lock:
                    self.err = str(e)
            time.sleep(1)

    def _apps(self):
        while True:
            try:
                o = subprocess.run([self.bin, "--query-compute-apps=gpu_bus_id,pid,process_name", "--format=csv,noheader"], capture_output=True, text=True, timeout=5).stdout
                apps = {}
                for line in o.splitlines():
                    c = [x.strip() for x in line.split(",")]
                    if len(c) >= 3:
                        apps.setdefault(c[0].lower(), []).append(f"{c[2].split('/')[-1]}(pid {c[1]})")
                with self.lock:
                    self.apps = apps
            except (OSError, subprocess.TimeoutExpired):
                pass
            time.sleep(1)

    def read(self, index):
        with self.lock:
            v = dict(self.latest.get(index) or {})
            jobs = list(self.apps.get(v.get("bus", ""), []))
            err = self.err
        if not v or time.time() - v["t"] > 3 * self.sample_ms / 1000 + 1:
            return {"util": None, "error": err or "nvidia-smi 출력 없음"}
        return {"util": v["util"], "mem_used_mib": v["mem_used_mib"], "mem_total_mib": v["mem_total_mib"], "jobs": jobs}


def _num(s):
    try:
        return float(s) if "." in s else int(s)
    except ValueError:
        return None


_PROM = re.compile(r'^([a-zA-Z_:][\w:]*)(\{(.*)\})?\s+([-+0-9.eE]+|NaN)')
_LBL = re.compile(r'(\w+)="((?:[^"\\]|\\.)*)"')


def prom_value(text, metric, labels):
    for line in text.splitlines():
        m = _PROM.match(line)
        if not m or m.group(1) != metric:
            continue
        got = dict(_LBL.findall(m.group(3) or ""))
        if all(got.get(k) == str(v) for k, v in (labels or {}).items()):
            return float(m.group(4))
    return None


class PrometheusSource:
    def __init__(self, src):
        self.src = src

    def read(self):
        try:
            with urllib.request.urlopen(self.src["url"], timeout=0.4) as r:
                text = r.read().decode("utf-8", "replace")
        except OSError as e:
            return {"util": None, "error": f"{self.src['url']}: {e}"}
        util = prom_value(text, self.src["metric"], self.src.get("labels"))
        out = {"util": None if util is None else round(util * float(self.src.get("scale", 1)), 1)}
        for key in ("mem_used", "mem_total"):
            m = self.src.get(key)
            if m:
                v = prom_value(text, m["metric"], m.get("labels"))
                out[key + "_mib"] = None if v is None else round(v * float(m.get("scale", 1)))
        if out["util"] is None:
            out["error"] = f"지표 {self.src['metric']} 없음"
        return out


class CommandSource:
    """명령 출력(JSON)에서 점 경로로 값을 꺼낸다. 예: {"cmd": [...], "util": "devices.0.utilization"}"""
    def __init__(self, src):
        self.src = src

    def read(self):
        try:
            o = subprocess.run(self.src["cmd"], capture_output=True, text=True, timeout=float(self.src.get("timeout_s", 0.8))).stdout
            j = json.loads(o)
        except (OSError, subprocess.TimeoutExpired, ValueError) as e:
            return {"util": None, "error": str(e)[:200]}
        out = {"util": _path(j, self.src["util"])}
        for key in ("mem_used", "mem_total"):
            if self.src.get(key):
                out[key + "_mib"] = _path(j, self.src[key])
        return out


def _path(j, p):
    for k in p.split("."):
        if isinstance(j, list):
            j = j[int(k)] if k.isdigit() and int(k) < len(j) else None
        elif isinstance(j, dict):
            j = j.get(k)
        else:
            return None
    return j


class SimSource:
    def __init__(self, dev, params, seed):
        self.sim = SimDevice(dev, params, seed)
        self.job = None

    def read(self):
        v = self.sim.read()
        v["jobs"] = [self.job] if self.job else []      # 부하 작업이 장치를 잡고 있는 동안 작업 배치로 표시
        return v


def build(node_cfg, sample_ms, rehearsal_params=None):
    """노드 설정으로 장치별 수집기를 만든다. {장치 id: 수집기}"""
    hub, out = None, {}
    for i, d in enumerate(node_cfg["devices"]):
        s = d["source"]
        t = s["type"]
        if t == "nvidia-smi":
            if hub is None:
                hub = NvidiaSmiHub(sample_ms, s.get("binary", "nvidia-smi"))
                hub.start()
            out[d["id"]] = _Indexed(hub, int(s["index"]))
        elif t == "prometheus":
            out[d["id"]] = PrometheusSource(s)
        elif t == "command":
            out[d["id"]] = CommandSource(s)
        elif t == "sim":
            p = dict(rehearsal_params["devices"][s["profile"]])
            out[d["id"]] = SimSource(d, p, seed=zlib.crc32(f"{node_cfg['name']}/{d['id']}".encode()))
        else:
            raise ValueError(f"알 수 없는 수집 방식: {t}")
    return out


class _Indexed:
    def __init__(self, hub, index):
        self.hub, self.index = hub, index

    def read(self):
        return self.hub.read(self.index)
