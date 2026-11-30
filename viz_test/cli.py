# SPDX-License-Identifier: LGPL-3.0-or-later
# Copyright (C) 2025-2026 OKESTRO AGI Co., Ltd. (오케스트로 AGI 주식회사)
"""시각화 반영 시간 시험 도구 명령: setup / check / run / report / clean / dashboard.

측정 방법
  - 상태 변화 발생 시각(t0): 노드 에이전트가 부하 작업의 수준을 바꾸고, 그 수준이 장치에 실제로 적용된 시각(노드 시계).
    관리 서버 시계로 바꿀 때는 check·run이 잰 노드별 시계 오차를 뺀다.
  - 대시보드 반영 시각(t1): 대시보드(웹 브라우저)가 그 장치의 새 상태를 화면에 그린 직후 보낸 반영 확인을 수집기가 받은 시각(관리 서버 시계).
  - 반영 시간 = t1 − t0. 반영 확인이 브라우저에서 관리 서버로 되돌아오는 시간도 들어가므로 실제 화면 표시보다 조금 길게(보수적으로) 잰다.
  - 구간: 수집(t0 → 새 상태를 담은 첫 표본) · 전달(표본 → 수집기 수신·판정) · 표시(수집기 → 대시보드 화면 반영 확인 수신).
"""
import argparse
import json
import os
import statistics
import sys
import threading
import time
import urllib.error
import urllib.request

from okestro_viz import conf

from . import VERSION
from .tables import kv, pad, rule, table

ROOT = conf.ROOT
RESULTS = os.environ.get("VIZ_RESULTS") or os.path.join(ROOT, "results")
SIM_NOTE = "리허설(가상 장치): 실제 AI반도체 없이 가상 장치로 실행한 값이며, 판정에는 실제 장치에서 잰 값을 쓴다"


def out(*a):
    print(*a, flush=True)


class HttpError(Exception):
    pass


def http(url, body=None, timeout=3.0):
    data = None if body is None else json.dumps(body, ensure_ascii=False).encode("utf-8")
    req = urllib.request.Request(url, data=data, headers={"Content-Type": "application/json"} if data else {}, method="POST" if data is not None else "GET")
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            return json.loads(r.read().decode("utf-8"))
    except (OSError, ValueError, urllib.error.URLError) as e:
        raise HttpError(f"{url}: {getattr(e, 'reason', e)}")


def save(name, data):
    os.makedirs(RESULTS, exist_ok=True)
    with open(os.path.join(RESULTS, name), "w", encoding="utf-8") as f:
        json.dump(data, f, ensure_ascii=False, indent=1)


def load(name):
    p = os.path.join(RESULTS, name)
    if not os.path.exists(p):
        return None
    with open(p, encoding="utf-8") as f:
        return json.load(f)


def now_iso():
    return time.strftime("%Y-%m-%dT%H:%M:%S%z")


class Env:
    def __init__(self):
        self.cfg, self.vcfg = conf.cluster(), conf.viz()
        self.plan = conf.load_json(os.environ.get("VIZ_PLAN") or "conf/plan.json")
        self.simulated = conf.simulated(self.cfg)
        c = self.cfg["collector"]
        self.curl = os.environ.get("VIZ_COLLECTOR") or c.get("local_url") or f"http://127.0.0.1:{c['port']}"   # 시험 도구는 관리 서버에서 돈다
        self.public = c.get("url")
        self.labels = self.vcfg["labels"]
        self.devices = [(n, d) for n in self.cfg["nodes"] for d in n["devices"]]

    def L(self, s):
        return self.labels.get(s or "unknown", s or "–")

    def state(self):
        return http(self.curl + "/api/state")

    def kinds(self):
        k = {}
        for _n, d in self.devices:
            k[d["kind"]] = k.get(d["kind"], 0) + 1
        return k


def clock(url, k=7):
    """노드 시계 − 관리 서버 시계 (초), 왕복 시간 (초). 왕복이 가장 짧았던 측정을 쓴다."""
    best = None
    for _ in range(k):
        t0 = time.time()
        r = http(url + "/time", timeout=2)
        t1 = time.time()
        rtt, off = t1 - t0, r["t"] - (t0 + t1) / 2
        if best is None or rtt < best[1]:
            best = (off, rtt)
    return best


def kinds_text(k):
    return ", ".join(f"{a} {b}개" for a, b in sorted(k.items()))


def clients_alive(st, alive_s):
    al = [c for c in st["clients"] if c.get("sse") and c.get("age_s", 99) <= alive_s]
    return al, [c for c in al if c.get("on_screen")]


def rules_text(E):
    r = E.vcfg["states"]
    return f"{E.L('idle')} < {r['idle_below']}% ≤ {E.L('normal')} < {r['overload_at']}% ≤ {E.L('overload')} (메모리 사용률 {r['mem_overload_at']}% 이상도 {E.L('overload')})"


def fmt_s(v, nd=2):
    return "–" if v is None else f"{v:.{nd}f}"


# ---------------------------------------------------------------- setup / clean
def setup(_a):
    E = Env()
    out(rule(f"[실행 환경 구성] 수집기·대시보드와 노드 에이전트  (viz-latency-test v{VERSION})"))
    try:
        st = E.state()
        out(kv("수집기·대시보드", f"실행 중 ({st['component']} v{st['version']}, 대시보드 {E.public}/)"))
    except HttpError as e:
        out(kv("수집기·대시보드", f"응답 없음: {e}"))
        return 2
    bad = []
    for n in E.cfg["nodes"]:
        try:
            i = http(n["agent"] + "/info")
            out(kv(f"노드 에이전트 {n['name']}", f"실행 중 (v{i['version']}, 장치 {len(i['devices'])}개, 수집 주기 {i['sample_ms']}ms)"))
        except HttpError as e:
            bad.append(n["name"])
            out(kv(f"노드 에이전트 {n['name']}", f"응답 없음: {e}"))
    if bad:
        out("  각 AI반도체 노드에서 시험 패키지 폴더의 ./okestro-node-agent start 를 실행하세요 (" + ", ".join(bad) + ").")
        return 2
    out(kv("확인", f"완료: 웹 브라우저로 대시보드 {E.public}/ 를 열 수 있습니다"))
    return 0


def release_all(E, quiet=False):
    for n in E.cfg["nodes"]:
        try:
            http(n["agent"] + "/load/release", {}, timeout=15)
        except HttpError as e:
            if not quiet:
                out(kv("부하 작업 해제", f"{n['name']} 실패: {e}"))


def clean(_a):
    E = Env()
    release_all(E, quiet=True)
    n = 0
    if os.path.isdir(RESULTS):
        for f in os.listdir(RESULTS):
            if f.endswith(".json"):
                os.remove(os.path.join(RESULTS, f))
                n += 1
    out(kv("정리", f"시험용 부하 작업 해제 · 결과 파일 {n}개 삭제 (results/)"))
    return 0


# ---------------------------------------------------------------- check
def check(_a):
    E = Env()
    out(rule(f"[환경 확인] 시각화 대상 AI반도체 · 상태 수집 주기 · 대시보드  (viz-latency-test v{VERSION})"))
    problems = []
    try:
        st = E.state()
    except HttpError as e:
        out(kv("수집기·대시보드", f"응답 없음: {e}"))
        out(kv("확인 결과", "준비 안 됨: 관리 서버에서 ./okestro-viz start 로 수집기·대시보드를 시작하세요"))
        save("check.json", {"time": now_iso(), "simulated": E.simulated, "ready": False, "problems": ["수집기 응답 없음"]})
        return 2
    out(kv("수집기·대시보드", f"실행 중 ({st['component']} v{st['version']}, 실행 위치 {st['host']}, 대시보드 {E.public}/)"))
    if E.simulated:
        out(kv("장치 종류", SIM_NOTE))
    out("")
    out("  ▶ 노드 에이전트 (AI반도체 노드의 상태 수집)")
    nodes, rows, tol = [], [], float(E.vcfg["clock_tolerance_ms"])
    stn = {n["name"]: n for n in st["nodes"]}
    for n in E.cfg["nodes"]:
        rec = {"name": n["name"], "label": n.get("label", ""), "agent": n["agent"]}
        try:
            i = http(n["agent"] + "/info")
            off, rtt = clock(n["agent"])
            sn = stn.get(n["name"], {})
            age = (st["time"] - sn["t_recv"]) if sn.get("t_recv") else None
            rec.update(ok=True, version=i["version"], sample_ms=i["sample_ms"], sources=sorted({d["source"] for d in i["devices"]}), devices=len(i["devices"]),
                       offset_ms=round(off * 1000, 2), rtt_ms=round(rtt * 1000, 2), last_recv_s=None if age is None else round(age, 2), simulated=i.get("simulated"))
            if age is None or age > 3 * i["sample_ms"] / 1000 + 1:
                problems.append(f"{n['name']} 표본이 수집기에 들어오지 않음")
            if abs(off * 1000) > tol:
                problems.append(f"{n['name']} 시계 오차 {off * 1000:.0f}ms (허용 ±{tol:.0f}ms, chrony 등으로 시각 동기화 필요)")
            rows.append([n.get("label", ""), n["name"], f"실행 중 v{i['version']}", "·".join(rec["sources"]), f"{i['sample_ms'] / 1000:.1f}초",
                         f"{off * 1000:+.1f}ms", f"{rtt * 1000:.1f}ms", "–" if age is None else f"{age:.1f}초 전"])
        except HttpError as e:
            rec.update(ok=False, error=str(e))
            problems.append(f"{n['name']} 노드 에이전트 응답 없음")
            rows.append([n.get("label", ""), n["name"], "응답 없음", "–", "–", "–", "–", "–"])
        nodes.append(rec)
    out(table(["서버", "노드", "노드 에이전트", "수집 방식", "수집 주기", "시계 오차", "왕복 시간", "최근 수신"], rows))
    prep, prep_bad = {}, []
    for n in E.cfg["nodes"]:
        try:
            r = http(n["agent"] + "/load/prepare", {"timeout_s": 120}, timeout=150)
            for i, v in r["devices"].items():
                prep[conf.device_id(n["name"], i)] = v
                if not v.get("ready"):
                    prep_bad.append(f"{n['name']}/{i}: {v.get('error')}")
        except HttpError as e:
            prep_bad.append(f"{n['name']}: {e}")
    if prep_bad:
        problems.append("부하 작업 준비 실패: " + "; ".join(prep_bad))
    time.sleep(1.2 * max([n.get("sample_ms", 500) for n in nodes if n.get("ok")] or [500]) / 1000)   # 부하 작업이 작업 배치에 나타나기를 기다린다
    st = E.state()
    out("")
    out("  ▶ 시각화 대상 AI반도체 (수집기가 지금 대시보드로 보내는 상태)")
    want = {conf.device_id(n["name"], d["id"]) for n, d in E.devices}
    devs = [d for d in st["devices"] if d["id"] in want]
    drows = []
    for d in devs:
        mem = f"{(d.get('mem_used_mib') or 0) / 1024:.1f}/{(d.get('mem_total_mib') or 0) / 1024:.0f} GiB" if d.get("mem_total_mib") else "–"
        drows.append([d["id"], d.get("label", ""), d["kind"], d["model"], "–" if d.get("util") is None else f"{d['util']:.0f}%", E.L(d["state"]), mem, ", ".join(d.get("jobs") or []) or "없음"])
    out(table(["장치", "서버", "종류", "모델", "사용률", "상태", "메모리", "작업 배치"], drows, right=(4,)))
    unknown = [d["id"] for d in devs if d["state"] == "unknown"]
    if unknown:
        problems.append("상태를 수집하지 못한 장치: " + ", ".join(unknown))
    kinds = {}
    for d in devs:
        kinds[d["kind"]] = kinds.get(d["kind"], 0) + 1
    out(kv("시각화 대상 AI반도체 수", f"{len(devs)}개 ({kinds_text(kinds)})", 26))
    sms = sorted({n.get("sample_ms") for n in nodes if n.get("ok")})
    sample_txt = "/".join(f"{s / 1000:.1f}" for s in sms) or "?"
    out(kv("상태 수집 주기", f"{sample_txt}초 (노드 에이전트가 수집 즉시 관리 서버로 전송) · 대시보드 갱신: 수신 즉시 밀어 보냄(SSE)", 26))
    out(kv("상태 판정 기준", rules_text(E), 26))
    offs = [abs(n["offset_ms"]) for n in nodes if n.get("ok")]
    clock_max = max(offs) if offs else None
    out(kv("시계 오차(최대)", ("–" if clock_max is None else f"{clock_max:.1f}ms (허용 ±{tol:.0f}ms): 측정 때 노드 시각을 관리 서버 시각으로 보정"), 26))
    al, vis = clients_alive(st, float(E.vcfg["client_alive_s"]))
    out(kv("대시보드 접속", (f"{len(al)}개 (화면에 표시 중 {len(vis)}개: {', '.join(c['client'] for c in vis) or '없음'})" if al else f"없음: run 전에 웹 브라우저로 {E.public}/ 를 열어 두세요"), 26))
    workers = sorted({v.get("worker", "") for v in prep.values() if v.get("ready")})
    out(kv("시험용 부하 작업", f"장치 {sum(1 for v in prep.values() if v.get('ready'))}개 준비됨 ({', '.join(workers)}, 대기 상태)" if not prep_bad else "준비 안 됨: " + "; ".join(prep_bad), 26))
    ready = not problems
    out(kv("확인 결과", "준비 완료" if ready else "준비 안 됨: " + "; ".join(problems), 26))
    save("check.json", {"time": now_iso(), "simulated": E.simulated, "ready": ready, "problems": problems,
                        "collector": {"component": st["component"], "version": st["version"], "host": st["host"], "url": E.public, "port": st["port"]},
                        "mgmt": E.cfg.get("mgmt", {}), "nodes": nodes, "devices": devs, "device_total": len(devs), "kinds": kinds,
                        "expected": {"total": len(E.devices), "kinds": E.kinds()}, "sample_ms": sms, "rules": E.vcfg["states"], "labels": E.labels,
                        "clock_max_ms": clock_max, "clock_tolerance_ms": tol, "clients": al, "clients_on_screen": [c["client"] for c in vis]})
    return 0 if ready else 2


# ---------------------------------------------------------------- run
class Events:
    """진행 상황을 다른 화면이 바로 그릴 수 있게 측정 결과를 한 줄씩(JSON Lines) 남긴다 (VIZ_EVENTS 가 있을 때만)."""
    def __init__(self):
        p = os.environ.get("VIZ_EVENTS")
        self.f = open(p, "a", encoding="utf-8") if p else None

    def __call__(self, **kw):
        if self.f:
            self.f.write(json.dumps(kw, ensure_ascii=False) + "\n")
            self.f.flush()


def expand(E, step):
    """단계 정의 → {장치 id: 수준}"""
    levels = {}
    for key, lv in step.items():
        ids = [conf.device_id(n["name"], d["id"]) for n, d in E.devices] if key == "*" else [key]
        for i in ids:
            levels[i] = lv
    return levels


def wait_display(E, changes, since, timeout):
    """changes의 장치마다 목표 상태의 반영 확인이 들어올 때까지 기다린다."""
    end = time.time() + timeout
    while True:
        lg = http(E.curl + f"/api/log?since={since - 0.5:.3f}")
        for c in changes:
            if c.get("ack"):
                continue
            tr = next((x for x in lg["transitions"] if x["device"] == c["device"] and x["to"] == c["to"] and x["t_recv"] >= c["t0"]), None)
            if not tr:
                continue
            ak = next((a for a in lg["acks"] if a["device"] == c["device"] and a["state"] == c["to"] and a["t_recv"] >= c["t0"] and (a["seq"] or 0) >= tr["seq"]), None)
            if not ak:
                continue
            c["transition"], c["ack"] = tr, ak
            ts = tr["t_sample"] - c["offset"]                      # 표본 시각(관리 서버 시계)
            c["latency"] = round(ak["t_recv"] - c["t0"], 4)
            c["parts"] = {"collect": round(ts - c["t0"], 4), "deliver": round(tr["t_recv"] - ts, 4), "display": round(ak["t_recv"] - tr["t_recv"], 4)}
            c["client"] = ak["client"]
            c["util"] = tr.get("util")
        if all(c.get("ack") for c in changes) or time.time() > end:
            return
        time.sleep(0.1)


def run(_a):
    E = Env()
    rounds = E.plan["rounds"]
    target = E.plan["target"]
    n_changes, cur = 0, {conf.device_id(n["name"], d["id"]): "idle" for n, d in E.devices}
    for r in rounds:
        for s in r["steps"]:
            for i, lv in expand(E, s).items():
                if target[lv] != cur[i]:
                    n_changes += 1
                    cur[i] = target[lv]
    out(rule(f"[반영 시간 측정] 부하 투입·종료 {len(rounds)}묶음 · 상태 변화 {n_changes}회 → 대시보드 표시까지 걸린 시간"))
    try:
        st = E.state()
    except HttpError as e:
        out(kv("수집기·대시보드", f"응답 없음: {e}"))
        return 2
    alive_s = float(E.vcfg["client_alive_s"])
    al, vis = clients_alive(st, alive_s)
    if not vis:
        out(kv("대시보드 접속", f"{len(al)}개 (화면에 표시 중 0개)"))
        out("")
        out("  [중단] 대시보드가 화면에 열려 있지 않습니다.")
        out(f"         웹 브라우저로 자원 상태 시각화 대시보드({E.public}/)를 열어 화면에 보이게 둔 뒤 다시 실행하세요.")
        out("         (반영 시간은 대시보드가 상태 변화를 화면에 그린 시각으로 재므로, 대시보드가 화면에 보여야 측정할 수 있습니다.)")
        return 3
    out(kv("대시보드 접속", f"{len(al)}개 (화면에 표시 중 {len(vis)}개: {', '.join(c['client'] for c in vis)})"))
    if E.simulated:
        out(kv("장치 종류", SIM_NOTE))
    offsets = {}
    for n in E.cfg["nodes"]:
        off, rtt = clock(n["agent"])
        offsets[n["name"]] = off
    out(kv("시계 오차 보정", ", ".join(f"{k} {v * 1000:+.1f}ms" for k, v in offsets.items()) + " (노드 시각 − 관리 서버 시각)"))
    for n in E.cfg["nodes"]:
        r = http(n["agent"] + "/load/prepare", {"timeout_s": 120}, timeout=150)
        bad = [f"{i}: {v.get('error')}" for i, v in r["devices"].items() if not v.get("ready")]
        if bad:
            out(kv("시험용 부하 작업", f"{n['name']} 준비 실패: " + "; ".join(bad)))
            return 2
    # 기준 상태: 모든 장치 유휴
    for n in E.cfg["nodes"]:
        http(n["agent"] + "/load/set", {"levels": {d["id"]: "off" for d in n["devices"]}}, timeout=30)
    t_end = time.time() + 15
    ids = [conf.device_id(n["name"], d["id"]) for n, d in E.devices]
    while time.time() < t_end:
        st = E.state()
        if all(next((d for d in st["devices"] if d["id"] == i), {}).get("state") == "idle" for i in ids):
            break
        time.sleep(0.2)
    else:
        out(kv("기준 상태", "장치가 유휴 상태로 돌아오지 않음: 다른 작업이 장치를 쓰고 있는지 확인하세요"))
        return 2
    time.sleep(float(E.vcfg["dwell_s"]))
    out(kv("기준 상태", f"장치 {len(ids)}개 모두 {E.L('idle')} 상태로 표시됨"))
    ev = Events()
    ev(kind="plan", rounds=[{"no": k + 1, "title": r["title"], "steps": len(r["steps"])} for k, r in enumerate(rounds)], total=n_changes, simulated=E.simulated)
    t_start = time.time()
    cur = {i: "idle" for i in ids}
    results, no = [], 0
    timeout, dwell = float(E.vcfg["step_timeout_s"]), float(E.vcfg["dwell_s"])
    stopped = None
    for ri, r in enumerate(rounds, 1):
        if stopped:
            break
        out("")
        out(f"  ▶ 묶음 {ri}/{len(rounds)} · {r['title']}")
        for si, s in enumerate(r["steps"], 1):
            _al, vis = clients_alive(E.state(), alive_s)
            if not vis:                     # 대시보드가 화면에서 사라지면(창을 가리거나 탭을 바꿈) 측정을 멈춘다
                stopped = "대시보드가 화면에 표시되지 않게 되어 측정을 멈췄습니다. 대시보드를 화면에 보이게 두고 다시 실행하세요."
                out(f"    [중단] {stopped}")
                break
            levels = expand(E, s)
            by_node = {}
            for i, lv in levels.items():
                node, dev = i.split("/", 1)
                by_node.setdefault(node, {})[dev] = lv
            t_req = time.time()
            res, ths = {}, []
            for node, lv in by_node.items():
                url = conf.node(E.cfg, node)["agent"]
                t = threading.Thread(target=lambda node=node, url=url, lv=lv: res.__setitem__(node, http(url + "/load/set", {"levels": lv}, timeout=30)))
                t.start()
                ths.append(t)
            for t in ths:
                t.join()
            changes = []
            for i, lv in levels.items():
                node, dev = i.split("/", 1)
                e = (res.get(node) or {}).get("events", {}).get(dev, {})
                if e.get("t") is None:
                    out(f"    [오류] {i} 부하 수준 변경 실패: {e.get('error')}")
                    return 2
                to = target[lv]
                if to == cur[i]:
                    continue
                no += 1
                changes.append({"no": no, "round": ri, "step": si, "device": i, "level": lv, "from": cur[i], "to": to, "offset": offsets[node],
                                "t0_node": e["t"], "t0": e["t"] - offsets[node], "simultaneous": len(levels) > 1})
                cur[i] = to
            wait_display(E, changes, t_req, timeout)
            for c in changes:
                p = c.get("parts") or {}
                lat = c.get("latency")
                txt = (f"반영 {lat:5.2f}초  (수집 {p['collect']:.2f} · 전달 {p['deliver']:.2f} · 표시 {p['display']:.2f})" if lat is not None else f"미반영 ({timeout:.0f}초 안에 대시보드 반영 확인 없음)")
                out(f"    [{c['no']:02d}] {c['device']:<22} {pad(E.L(c['from']) + ' → ' + E.L(c['to']), 18)} {txt}")
                rec = {k: c.get(k) for k in ("no", "round", "step", "device", "level", "from", "to", "simultaneous", "t0", "t0_node", "offset", "latency", "parts", "client", "util")}
                rec["t_ack"] = (c.get("ack") or {}).get("t_recv")
                rec["t_transition"] = (c.get("transition") or {}).get("t_recv")
                results.append(rec)
                ev(kind="measure", **{k: rec[k] for k in ("no", "round", "step", "device", "from", "to", "latency", "parts", "simultaneous")}, from_label=E.L(c["from"]), to_label=E.L(c["to"]))
            time.sleep(dwell)
    release_all(E)
    if stopped:
        ev(kind="done", total=len(results), stopped=stopped)
        save("run.json", {"time": now_iso(), "simulated": E.simulated, "stopped": stopped, "results": results, "total": len(results)})
        return 3
    lat = [r["latency"] for r in results if r["latency"] is not None]
    secs = time.time() - t_start
    out("")
    out(kv("측정한 상태 변화", f"{len(results)}회 (대시보드 반영 확인 {len(lat)}회, 미반영 {len(results) - len(lat)}회)"))
    if lat:
        out(kv("반영 시간", f"최대 {max(lat):.2f}초 · 평균 {statistics.mean(lat):.2f}초 · 최소 {min(lat):.2f}초"))
    out(kv("측정 소요 시간", f"{secs:.0f}초"))
    out(kv("결과 파일", "results/run.json"))
    save("run.json", {"time": now_iso(), "simulated": E.simulated, "rounds": [{"no": k + 1, "title": r["title"], "steps": r["steps"]} for k, r in enumerate(rounds)],
                      "results": results, "total": len(results), "displayed": len(lat), "seconds": round(secs, 1), "offsets_ms": {k: round(v * 1000, 2) for k, v in offsets.items()},
                      "clients": [c["client"] for c in vis], "labels": E.labels, "rules": E.vcfg["states"], "criterion_s": E.vcfg["criterion_s"],
                      "sample_ms": sorted({n.get("sample_ms", E.cfg.get("sample_ms")) for n in E.cfg["nodes"]})})
    ev(kind="done", total=len(results), displayed=len(lat), max=max(lat) if lat else None)
    return 0


# ---------------------------------------------------------------- report
def pct(vals, p):
    v = sorted(vals)
    if not v:
        return None
    k = (len(v) - 1) * p
    lo, hi = int(k), min(int(k) + 1, len(v) - 1)
    return v[lo] + (v[hi] - v[lo]) * (k - lo)


def report(_a):
    E = Env()
    out(rule("[결과 확인·판정] 상태 변화 → 대시보드 반영 시간"))
    r = load("run.json")
    if not r:
        out("  측정 결과가 없습니다. 먼저 ./viz-latency-test.sh run 을 실행하세요.")
        return 2
    crit = float(E.vcfg["criterion_s"])
    res = r["results"]
    out(f"  ▶ 회차별 반영 시간 (측정 {r['time']}, 상태 변화 {len(res)}회)")
    rows = []
    for x in res:
        p = x.get("parts") or {}
        rows.append([x["no"], f"{x['round']}-{x['step']}", x["device"], f"{E.L(x['from'])} → {E.L(x['to'])}", "동시" if x["simultaneous"] else "단일",
                     fmt_s(x["latency"]), fmt_s(p.get("collect")), fmt_s(p.get("deliver")), fmt_s(p.get("display"))])
    out(table(["회차", "묶음-단계", "장치", "상태 변화", "변화", "반영 시간(초)", "수집(초)", "전달(초)", "표시(초)"], rows, right=(0, 5, 6, 7, 8)))
    lat = [x["latency"] for x in res if x["latency"] is not None]
    miss = [x for x in res if x["latency"] is None]
    out("")
    out("  ▶ 상태 변화 종류별")
    kinds = []
    for x in res:
        k = (x["from"], x["to"])
        if k not in kinds:
            kinds.append(k)
    krows = []
    for k in kinds:
        v = [x["latency"] for x in res if (x["from"], x["to"]) == k and x["latency"] is not None]
        krows.append([f"{E.L(k[0])} → {E.L(k[1])}", len([x for x in res if (x["from"], x["to"]) == k]), fmt_s(max(v) if v else None), fmt_s(statistics.mean(v) if v else None)])
    out(table(["상태 변화", "횟수", "최대(초)", "평균(초)"], krows, right=(1, 2, 3)))
    mx = max(res, key=lambda x: -1 if x["latency"] is None else x["latency"]) if lat else None
    parts = {k: [x["parts"][k] for x in res if x.get("parts")] for k in ("collect", "deliver", "display")}
    verdict = bool(lat) and not miss and max(lat) <= crit
    out("")
    out("  ▶ 판정")
    out(kv("측정 횟수", f"{len(res)}회 (반영 확인 {len(lat)}회, 미반영 {len(miss)}회)", 24))
    if lat:
        out(kv("반영 시간 최대값", f"{max(lat):.2f}초 (회차 {mx['no']}, {mx['device']} {E.L(mx['from'])} → {E.L(mx['to'])})", 24))
        out(kv("반영 시간 평균", f"{statistics.mean(lat):.2f}초 (95백분위 {pct(lat, 0.95):.2f}초, 최소 {min(lat):.2f}초)", 24))
        out(kv("구간별 평균", f"수집 {statistics.mean(parts['collect']):.2f}초 · 전달 {statistics.mean(parts['deliver']):.3f}초 · 표시 {statistics.mean(parts['display']):.3f}초", 24))
    out(kv("판정기준", f"{crit:g}초 이하 (최대값 기준)", 24))
    out(kv("판정", "충족" if verdict else "미충족", 24))
    if r.get("simulated"):
        out(kv("장치 종류", SIM_NOTE, 24))
    save("report.json", {"time": now_iso(), "simulated": r.get("simulated"), "run_time": r["time"], "total": len(res), "displayed": len(lat), "missing": len(miss),
                         "max": max(lat) if lat else None, "max_at": mx and {k: mx[k] for k in ("no", "device", "from", "to")},
                         "mean": round(statistics.mean(lat), 4) if lat else None, "p95": round(pct(lat, 0.95), 4) if lat else None, "min": min(lat) if lat else None,
                         "parts_mean": {k: round(statistics.mean(v), 4) for k, v in parts.items() if v}, "criterion_s": crit, "verdict": verdict,
                         "kinds": [{"from": k[0], "to": k[1], "count": row[1], "max": None if row[2] == "–" else float(row[2]), "mean": None if row[3] == "–" else float(row[3])} for k, row in zip(kinds, krows)],
                         "results": res, "labels": E.labels})
    return 0


# ---------------------------------------------------------------- dashboard (지금 표시 상태를 JSON 으로, 읽기 전용)
def dashboard(_a):
    E = Env()
    try:
        st = E.state()
    except HttpError as e:
        print(json.dumps({"alive": False, "error": str(e), "public_url": E.public, "port": E.cfg["collector"]["port"], "simulated": E.simulated}, ensure_ascii=False))
        return 0
    al, vis = clients_alive(st, float(E.vcfg["client_alive_s"]))
    print(json.dumps({"alive": True, "public_url": E.public, "port": st["port"], "simulated": E.simulated, "component": st["component"], "version": st["version"],
                      "host": st["host"], "time": st["time"], "labels": st["labels"], "rules": st["rules"], "devices": st["devices"], "nodes": st["nodes"],
                      "clients": st["clients"], "alive_clients": [c["client"] for c in al], "on_screen": [c["client"] for c in vis]}, ensure_ascii=False))
    return 0


def main(argv=None):
    ap = argparse.ArgumentParser(prog="viz_test")
    sub = ap.add_subparsers(dest="cmd")
    for name in ("setup", "check", "run", "report", "clean", "dashboard"):
        sub.add_parser(name)
    a = ap.parse_args(argv)
    fn = {"setup": setup, "check": check, "run": run, "report": report, "clean": clean, "dashboard": dashboard}.get(a.cmd)
    if not fn:
        ap.print_help()
        return 1
    try:
        return fn(a)
    except HttpError as e:
        out(f"  [오류] 응답 없음: {e}")
        return 2
    except KeyboardInterrupt:
        try:
            release_all(Env(), quiet=True)
        except Exception:
            pass
        out("  중단했습니다.")
        return 130


if __name__ == "__main__":
    sys.exit(main())
