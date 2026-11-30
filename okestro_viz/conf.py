# SPDX-License-Identifier: LGPL-3.0-or-later
# Copyright (C) 2025-2026 OKESTRO AGI Co., Ltd. (오케스트로 AGI 주식회사)
"""설정 파일 읽기와 장치 상태 판정 규칙.

설정 파일은 저장소 최상위의 conf/ 에 있다. 다른 위치에서 실행할 때는 VIZ_ROOT 로 최상위 폴더를,
VIZ_CLUSTER_CONF 로 클러스터 구성 파일(리허설용 등)을 바꿀 수 있다.
"""
import json
import os

ROOT = os.environ.get("VIZ_ROOT") or os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


def path(p):
    return p if os.path.isabs(p) else os.path.join(ROOT, p)


def load_json(p):
    with open(path(p), encoding="utf-8") as f:
        return json.load(f)


def cluster():
    """클러스터 구성 (노드·에이전트 주소·장치·수집 방식). 리허설에서는 VIZ_CLUSTER_CONF 로 다른 파일을 쓴다."""
    return load_json(os.environ.get("VIZ_CLUSTER_CONF") or "conf/cluster.json")


def viz():
    return load_json(os.environ.get("VIZ_CONF") or "conf/viz.json")


def rehearsal():
    return load_json("conf/rehearsal.json")


def node(cfg, name):
    for n in cfg["nodes"]:
        if n["name"] == name:
            return n
    raise KeyError(f"conf에 없는 노드: {name}")


def device_id(node_name, dev_id):
    return f"{node_name}/{dev_id}"


def simulated(cfg):
    return any(d.get("source", {}).get("type") == "sim" for n in cfg["nodes"] for d in n["devices"])


STATES = ("idle", "normal", "overload")


def state_of(util, mem_used, mem_total, rules):
    """장치 상태 판정: 유휴(사용률 < idle_below) / 사용 중 / 과부하(사용률 ≥ overload_at 또는 메모리 사용률 ≥ mem_overload_at).

    사용률을 읽지 못하면 'unknown'(수집 안 됨)이다.
    """
    if util is None:
        return "unknown"
    mem_pct = (100.0 * mem_used / mem_total) if (mem_total and mem_used is not None) else 0.0
    if util >= rules["overload_at"] or mem_pct >= rules["mem_overload_at"]:
        return "overload"
    if util < rules["idle_below"]:
        return "idle"
    return "normal"
