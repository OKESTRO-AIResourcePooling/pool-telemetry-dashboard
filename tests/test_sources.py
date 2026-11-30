# SPDX-License-Identifier: LGPL-3.0-or-later
# Copyright (C) 2025-2026 OKESTRO AGI Co., Ltd. (오케스트로 AGI 주식회사)
import os
import stat
import sys
import time

import pytest

from okestro_viz import sources
from okestro_viz.simdev import SimDevice

PARAMS = {"window_s": 1.0, "query_ms": 0, "full_util": [100, 100], "idle_util": [0, 0],
          "mem_total_mib": 1000, "mem_idle_mib": 10, "mem_load_mib": 500}


def test_simdevice_window_average():
    d = SimDevice({"id": "g"}, PARAMS, seed=1)
    d.set_level("full", t=100.0)
    assert d.read(now=100.0)["util"] == 0
    assert d.read(now=100.5)["util"] == 50          # 1초 창의 절반만 부하
    assert d.read(now=101.0)["util"] == 100
    d.set_level("light", t=101.0)
    assert d.read(now=102.0)["util"] == 50
    v = d.read(now=102.0)
    assert v["mem_used_mib"] == 510 and v["mem_total_mib"] == 1000
    d.set_level("off", t=102.0)
    assert d.read(now=103.5) == {"util": 0, "mem_used_mib": 10, "mem_total_mib": 1000}


def test_prom_value():
    text = "\n".join([
        "# HELP x", 'npu_util{device="npu0",node="a"} 12.5', 'npu_util{device="npu1"} 80', "plain 3", 'esc{l="a\\"b"} 7'])
    assert sources.prom_value(text, "npu_util", {"device": "npu1"}) == 80.0
    assert sources.prom_value(text, "npu_util", {"device": "npu0"}) == 12.5
    assert sources.prom_value(text, "plain", None) == 3.0
    assert sources.prom_value(text, "npu_util", {"device": "npu9"}) is None
    assert sources.prom_value(text, "esc", {"l": 'a\\"b'}) == 7.0


def test_command_source_json_path(tmp_path):
    src = sources.CommandSource({"cmd": [sys.executable, "-c", 'import json;print(json.dumps({"devices":[{"u":42,"m":{"used":5,"total":9}}]}))'],
                                 "util": "devices.0.u", "mem_used": "devices.0.m.used", "mem_total": "devices.0.m.total", "timeout_s": 10})
    assert src.read() == {"util": 42, "mem_used_mib": 5, "mem_total_mib": 9}
    bad = sources.CommandSource({"cmd": [sys.executable, "-c", "print('not json')"], "util": "x", "timeout_s": 10})
    assert bad.read()["util"] is None


def test_build_sim_and_unknown():
    node = {"name": "n", "devices": [{"id": "g", "kind": "GPU", "model": "m", "source": {"type": "sim", "profile": "p"}}]}
    out = sources.build(node, 500, {"devices": {"p": PARAMS}})
    v = out["g"].read()
    assert v["util"] == 0 and v["jobs"] == []
    with pytest.raises(ValueError):
        sources.build({"name": "n", "devices": [{"id": "x", "source": {"type": "nope"}}]}, 500)


@pytest.mark.skipif(os.name != "posix", reason="POSIX 셸 필요")
def test_nvidia_smi_hub_with_fake_binary(tmp_path):
    fake = tmp_path / "nvidia-smi"
    fake.write_text("#!/bin/sh\n"
                    'case "$1" in\n'
                    "  --query-gpu=*) i=0; while [ $i -lt 40 ]; do echo '0, 00000000:01:00.0, 77, 1024, 24564'; "
                    "echo '1, 00000000:02:00.0, 3, 410, 24564'; sleep 0.05; i=$((i+1)); done ;;\n"
                    "  --query-compute-apps=*) echo '00000000:01:00.0, 4242, /usr/bin/python3' ;;\n"
                    "esac\n")
    fake.chmod(fake.stat().st_mode | stat.S_IEXEC)
    hub = sources.NvidiaSmiHub(100, str(fake))
    hub.start()
    end = time.time() + 5
    while time.time() < end and (hub.read(0)["util"] is None or not hub.read(0).get("jobs")):
        time.sleep(0.05)
    v0, v1 = hub.read(0), hub.read(1)
    assert v0["util"] == 77 and v0["mem_used_mib"] == 1024 and v0["jobs"] == ["python3(pid 4242)"]
    assert v1["util"] == 3 and v1["jobs"] == []
    assert hub.read(5)["util"] is None
