# SPDX-License-Identifier: LGPL-3.0-or-later
# Copyright (C) 2025-2026 OKESTRO AGI Co., Ltd. (오케스트로 AGI 주식회사)
import json

from okestro_viz import conf

RULES = {"idle_below": 10, "overload_at": 90, "mem_overload_at": 90}


def test_state_of():
    assert conf.state_of(None, 1, 2, RULES) == "unknown"
    assert conf.state_of(0, 0, 100, RULES) == "idle"
    assert conf.state_of(9.9, None, None, RULES) == "idle"
    assert conf.state_of(10, 0, 100, RULES) == "normal"
    assert conf.state_of(89, 50, 100, RULES) == "normal"
    assert conf.state_of(90, 0, 100, RULES) == "overload"
    assert conf.state_of(20, 95, 100, RULES) == "overload"          # 메모리 사용률로도 과부하
    assert conf.state_of(20, 95, 0, RULES) == "normal"              # 총량을 모르면 메모리 기준은 쓰지 않는다


def test_shipped_config_is_consistent():
    cfg = conf.cluster()
    ids = [conf.device_id(n["name"], d["id"]) for n in cfg["nodes"] for d in n["devices"]]
    assert len(ids) == len(set(ids)) == 4
    assert not conf.simulated(cfg)
    assert {d["kind"] for n in cfg["nodes"] for d in n["devices"]} == {"GPU", "NPU"}
    v = conf.viz()
    assert v["criterion_s"] == 5.0 and set(v["labels"]) >= set(conf.STATES) | {"unknown"}
    assert set(conf.rehearsal()["devices"]) == {"gpu-96g", "npu-48g", "gpu-24g"}


def test_cluster_override(tmp_path, monkeypatch):
    p = tmp_path / "c.json"
    p.write_text(json.dumps({"nodes": [{"name": "a", "devices": [{"id": "x", "source": {"type": "sim"}}]}]}))
    monkeypatch.setenv("VIZ_CLUSTER_CONF", str(p))
    cfg = conf.cluster()
    assert conf.simulated(cfg) and conf.node(cfg, "a")["name"] == "a"
    try:
        conf.node(cfg, "b")
    except KeyError:
        pass
    else:
        raise AssertionError("없는 노드는 KeyError")
