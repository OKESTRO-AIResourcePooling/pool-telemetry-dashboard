# SPDX-License-Identifier: LGPL-3.0-or-later
# Copyright (C) 2025-2026 OKESTRO AGI Co., Ltd. (오케스트로 AGI 주식회사)
import json
import socket
import threading
from http.server import ThreadingHTTPServer

import pytest


def free_port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


@pytest.fixture
def sim_cluster(tmp_path, monkeypatch):
    """가상 장치로 된 노드 2개(장치 4개)의 클러스터 구성. 수집기·에이전트 포트는 비어 있는 것으로 고른다."""
    cport = free_port()
    p1, p2 = free_port(), free_port()
    cfg = {
        "mgmt": {"name": "mgmt", "label": "관리 서버"},
        "collector": {"host": "127.0.0.1", "bind": "127.0.0.1", "port": cport, "url": f"http://127.0.0.1:{cport}"},
        "sample_ms": 100,
        "nodes": [
            {"name": "node-a", "label": "노드 A", "agent": f"http://127.0.0.1:{p1}", "bind": "127.0.0.1", "port": p1,
             "devices": [{"id": "gpu0", "kind": "GPU", "model": "GPU A", "source": {"type": "sim", "profile": "gpu-96g"}},
                         {"id": "npu0", "kind": "NPU", "model": "NPU A", "source": {"type": "sim", "profile": "npu-48g"}}]},
            {"name": "node-b", "label": "노드 B", "agent": f"http://127.0.0.1:{p2}", "bind": "127.0.0.1", "port": p2,
             "devices": [{"id": "gpu0", "kind": "GPU", "model": "GPU B", "source": {"type": "sim", "profile": "gpu-24g"}},
                         {"id": "gpu1", "kind": "GPU", "model": "GPU B", "source": {"type": "sim", "profile": "gpu-24g"}}]},
        ],
    }
    path = tmp_path / "cluster.json"
    path.write_text(json.dumps(cfg, ensure_ascii=False), encoding="utf-8")
    monkeypatch.setenv("VIZ_CLUSTER_CONF", str(path))
    return cfg


def serve(handler_cls, port):
    """핸들러를 스레드 서버로 띄우고 서버를 돌려준다 (테스트 끝에 shutdown)."""
    srv = ThreadingHTTPServer(("127.0.0.1", port), handler_cls)
    srv.daemon_threads = True
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    return srv
