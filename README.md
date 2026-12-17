# pool-telemetry-dashboard

AI반도체(GPU·NPU) 자원 풀의 **자원 상태 텔레메트리 집계·상태 판정·알림**과, 장치 상태 변화를 곧바로 화면에 그리는 **실시간 자원 상태 시각화 대시보드**, 그리고 그 반영 시간을 재는 **시험 도구**입니다.

[![CI](https://github.com/OKESTRO-AIResourcePooling/pool-telemetry-dashboard/actions/workflows/ci.yml/badge.svg)](https://github.com/OKESTRO-AIResourcePooling/pool-telemetry-dashboard/actions/workflows/ci.yml)
[![License](https://img.shields.io/badge/license-LGPL--3.0-blue.svg)](COPYING.LESSER)
![Python](https://img.shields.io/badge/python-3.10%2B-blue.svg)

## 과제에서의 자리

「AI반도체 컴퓨팅 자원분해 및 자원풀링 기술 개발」 과제의 자원관리 플랫폼 가운데 **대규모 클러스터 실시간 자원 상태 시각화**를 맡는 구성 요소입니다.

이 저장소는 과제 컨소시엄(주관 오케스트로 AGI와 참여기관)의 공동 연구개발 성과물입니다. 참여기관과 역할은 [조직 소개](https://github.com/OKESTRO-AIResourcePooling)에 정리되어 있습니다.

- 성능지표 5 「실시간 자원 상태 시각화」: AI반도체 클러스터 환경에서 다수 연산 자원의 상태를 동시에 실시간으로 모니터링하고 시각화하는 데 걸리는 시간
- 목표: 1단계 5초 이하, 2단계 1초 미만
- 이 저장소의 시험 도구는 장치 상태가 바뀐 때부터 대시보드 화면에 그 상태가 그려질 때까지의 시간을 회차별로 재고 최대값으로 판정합니다(2026년 공인시험 재현 도구).

표준 라이브러리만 사용하며, 실제 장치가 없어도 가상 장치로 전체 경로를 돌려 볼 수 있습니다.

## 구성

```
AI반도체 노드                         관리 서버                                        웹 브라우저
노드 에이전트 ──표본(0.5초마다, 바로 전송)──▶ 수집기 ──상태 판정──▶ SSE 즉시 전송 ──▶ 대시보드
 (nvidia-smi, 익스포터, CLI)            │  상태 전이 기록                         │ 그린 다음 프레임
 /metrics                              │  반영 확인 기록 ◀── POST /api/ack ───────┘
                                       └─ 장치별 시간 창 집계 → 알림 규칙 → /api/alerts, /metrics
```

| 구성 요소 | 실행 | 역할 |
|---|---|---|
| 노드 에이전트 (`okestro_viz.agent`) | `./okestro-node-agent start` | 장치 상태를 짧은 주기(기본 0.5초)로 읽어 표본마다 수집기로 바로 보냄, `/metrics`, 시험용 부하 제어 |
| 수집기·대시보드 (`okestro_viz.collector`, `dashboard.html`) | `./okestro-viz start` | 표본 수신 즉시 상태 판정, 대시보드로 밀어 보냄(Server-Sent Events), 화면 반영 확인 기록, 시간 창 집계·알림 |
| 텔레메트리 (`okestro_viz.telemetry`) | 라이브러리 | 시간 창 집계, 수집 안 됨 표시, 노드 상태 판정, 지속 조건 알림, Prometheus 텍스트 노출 |
| 시험 도구 (`viz_test`) | `./viz-latency-test.sh` | 부하 작업으로 상태를 바꾸고 대시보드 반영 시간을 회차별로 재서 판정 |

## 1. 텔레메트리 집계·상태 판정·알림 (`okestro_viz.telemetry`)

Host·Node 에이전트와 RDMA 계층에서 올라오는 지표(가속기 사용률, 메모리 사용률, RDMA 전송량, 큐 깊이, 온도 등)를 노드·지표 키로 받아 시간 창(기본 60초) 안의 평균·최대·최소·표본 수·최근값으로 집계합니다.
수집 경로가 없는 지표는 임의값으로 채우지 않고 `not_collected`(수집 안 됨)로 표시합니다.

```python
from okestro_viz.telemetry import AlertRule, Sample, TelemetryAggregator, classify_node, render_prometheus

agg = TelemetryAggregator(window_sec=60, nodes=["n1", "n2", "n3"])     # n3 처럼 보고가 없는 노드도 '수집 안 됨'으로 나타난다
agg.ingest(Sample("n1", "accel_util", 93.0))
agg.ingest(Sample("n1", "queue_depth", 2))

a = agg.aggregate()
a["n1"]["accel_util"]        # {'avg': 93.0, 'max': 93.0, 'min': 93.0, 'n': 1, 'last': 93.0, 'last_at': ...}
a["n1"]["rdma_tx_mbps"]      # 'not_collected'
classify_node(a["n1"])       # 'overloaded'  (idle · normal · busy · overloaded · unknown)

rules = [AlertRule("accel_hot", "accel_util", ">", 90, for_sec=30, severity="critical")]
agg.evaluate(rules)          # 조건이 30초 이어진 뒤부터 알림 이벤트, 발생·해소는 agg.alerts 에 한 번씩
print(render_prometheus(a, alerts=agg.active_alerts()))
```

| 기능 | 내용 |
|---|---|
| 집계 | 평균·최대·최소·표본 수·최근값·최근 시각, 기대 지표 누락과 보고 없는 노드는 수집 안 됨 |
| 상태 판정 | 사용률 평균 ≥ 90% 또는 큐 깊이 ≥ 8 이면 overloaded, ≥ 70% busy, < 10% 이고 대기 작업 없으면 idle, 그 밖 normal, 사용률 미수집 unknown (기준은 인자로 바꿈) |
| 알림 규칙 | 비교 연산(`> >= < <= == !=`), 임계값, 지속 시간, 심각도(info·warning·critical), 비교할 집계값(last·avg·max·min). 수집 안 된 지표는 평가하지 않음 |
| Prometheus | 지표별 `_avg`·`_max`·`_min`·`_last`·`_samples`와 수집 여부 `_collected`(1·0), 상태별 `node_state`, 활성 알림 `alert_active` |

## 2. 실시간 자원 상태 시각화

### 동작

| 상태 | 판정 기준 (`conf/viz.json`) |
|---|---|
| 유휴 | 사용률 10% 미만 |
| 사용 중 | 사용률 10% 이상 90% 미만 |
| 과부하 | 사용률 90% 이상 또는 메모리 사용률 90% 이상 |
| 수집 안 됨 | 사용률을 읽지 못했거나 3초 넘게 표본이 오지 않음 |

- 대시보드에는 따로 새로 고침 주기가 없습니다. 수집기가 표본을 받는 즉시 밀어 보내고, 밀린 갱신은 가장 최근 것만 보냅니다.
- 사용률은 장치가 지난 표본 구간 동안 연산한 시간 비율입니다(nvidia-smi `utilization.gpu`의 표본 구간은 1/6~1초). 상태가 바뀐 뒤 사용률이 기준을 넘기까지 걸리는 이 수집 구간이 반영 시간의 대부분을 차지합니다.
- 대시보드는 장치별 사용률·상태·작업 배치(실행 중인 프로세스)·메모리·최근 60초 추이를 보여 주고, 상태가 바뀐 장치를 그린 다음 화면 그리기 때 수집기에 반영 확인(`/api/ack`)을 보냅니다. 2초마다 접속 유지 신호(`/api/hello`)로 화면 표시 여부도 알립니다.
- 노드 에이전트(`:9510/metrics`, `okestro_accel_utilization_percent` 등)와 수집기(`:8095/metrics`, `okestro_viz_device_state`, `okestro_viz_window_*` 등)는 Prometheus 형식 지표를 내보내므로 Prometheus로 이력을 저장하고 Grafana로 볼 수 있습니다. 실시간 경로는 Prometheus를 거치지 않습니다.

### 장치 상태 수집 방식 (`conf/cluster.json`의 `source`)

| `type` | 내용 |
|---|---|
| `nvidia-smi` | `nvidia-smi --query-gpu=... -lms <주기>`를 계속 띄워 두고 노드의 GPU 전체를 한 프로세스로 읽음, 실행 중인 프로세스는 1초마다 |
| `prometheus` | 장치 벤더의 메트릭 익스포터에서 지표 하나(라벨로 장치 선택, `scale`로 단위 변환) |
| `command` | 명령을 실행해 JSON 출력에서 점 경로로 값을 꺼냄 (예: `devices.0.utilization`) |
| `sim` | 리허설용 가상 장치 (`conf/rehearsal.json` 가정값) |

### HTTP 엔드포인트

| 구성 요소 | 경로 | 내용 |
|---|---|---|
| 수집기 | `GET /` | 대시보드 |
| | `GET /api/stream` | 대시보드 갱신 스트림 (SSE) |
| | `POST /api/ingest` · `/api/ack` · `/api/hello` | 표본 수신, 화면 반영 확인, 접속 유지 신호 |
| | `GET /api/state` · `/api/log?since=t` · `/api/time` | 지금 상태, 상태 전이·반영 확인 기록, 수집기 시각 |
| | `GET /api/alerts` | 활성 알림과 최근 발생·해소 이력 |
| | `GET /metrics` | Prometheus 형식 지표 |
| 노드 에이전트 | `GET /info` · `/devices` · `/time` · `/metrics` | 에이전트 정보, 최근 표본, 시계 비교, 지표 |
| | `POST /load/prepare` · `/load/set` · `/load/release` | 시험용 부하 작업 준비·수준 변경(off·light·full)·해제 |

### 실행

```bash
# AI반도체 노드마다
./okestro-node-agent start                 # 노드 이름 = 호스트 이름 (다르면 ./okestro-node-agent start <노드 이름>)

# 관리 서버
./okestro-viz start                        # 대시보드 http://<관리 서버>:8095/
```

`conf/cluster.json`의 노드 이름·주소(`pool-mgmt-01`, `pool-gpu-npu-01`, `pool-gpu-01`)는 예시입니다. 실제 호스트 이름과 주소로 바꾸고, 방화벽에서 관리 서버와 노드 사이의 9510·8095 포트, 브라우저에서 관리 서버 8095 포트를 엽니다.

## 3. 알림 규칙 (`conf/alerts.json`)

수집기는 받은 표본을 대시보드로 보낸 뒤 장치별 시간 창 집계에 넣고, 알림 규칙을 실시간 표시 경로와 별도의 주기(`eval_s`)로 평가한다. 집계는 수집기 시계를 기준으로 한다.

```json
{"window_s": 60, "eval_s": 1.0,
 "rules": [{"name": "accel_saturated", "metric": "accel_util", "op": ">=", "threshold": 90, "stat": "avg", "for_sec": 30, "severity": "warning"},
           {"name": "accel_memory_high", "metric": "mem_used_pct", "op": ">=", "threshold": 90, "stat": "last", "for_sec": 10, "severity": "critical"}]}
```

결과는 `GET /api/alerts`, `/metrics`의 `okestro_viz_window_alert_active`, 이벤트 기록(`logs/collector-events.jsonl`의 `"ev": "alert"`)에 기록된다.

다음 경우에는 규칙 설정을 오류로 거부하며 수집기가 시작하지 않는다.

- 정의되지 않은 키, 연산자, 집계값(`stat`), 심각도(`severity`)를 사용한 경우
- 필수 키(`name`, `metric`, `op`, `threshold`)가 누락된 경우
- `threshold`가 유한한 숫자가 아닌 경우
- `metric`이 수집기가 집계하는 지표(`accel_util`, `mem_used_pct`)가 아닌 경우
- 규칙 이름이 중복된 경우

## 4. 반영 시간 시험 도구 (`viz_test`)

AI반도체에 부하 작업을 넣고 빼며 상태 변화를 반복해서 일으키고, 변화마다 대시보드가 새 상태를 화면에 그리기까지의 시간을 잽니다.

- 판정기준: **5초 이하** (상태 변화 → 대시보드 반영 시간의 최대값, 1단계 목표). 미반영이 하나라도 있으면 미충족
- 부하 계획(`conf/plan.json`): 단일 장치 투입·종료 4묶음(8회) → 4개 동시 투입·종료(8회) → 4개 동시 50%·최대·멈춤(12회) → 4개 동시 투입·종료 반복(8회), 합계 상태 변화 36회

| 값 | 내용 |
|---|---|
| t0 상태 변화 발생 | 노드 에이전트가 부하 작업 수준(off·light·full)을 바꾸고, 그 수준이 장치에 적용된 직후 부하 작업이 알려 준 시각(노드 시계). 부하 작업은 미리 띄워 두므로 초기화 시간은 들어가지 않음 |
| 시계 보정 | 측정 직전 노드별 시계 오차(노드 − 관리 서버)를 HTTP 왕복 7번으로 재서 왕복이 가장 짧은 값을 씀. `check`에서 ±50ms를 넘으면 준비 안 됨 |
| t1 대시보드 반영 | 대시보드가 그 장치의 목표 상태(full → 과부하, light → 사용 중, off → 유휴)를 그린 뒤 보낸 반영 확인을 수집기가 받은 시각(관리 서버 시계). 대시보드가 여럿이면 가장 먼저 그린 것 |
| 반영 시간 | t1 − t0. 반영 확인이 브라우저에서 관리 서버로 되돌아오는 시간까지 들어가므로 보수적인 값 |
| 구간 | 수집(t0 → 새 상태를 담은 첫 표본), 전달(표본 → 수집기 수신·판정), 표시(수집기 → 반영 확인 수신) |
| 미반영 | 단계마다 15초 안에 반영 확인이 없으면 미반영 |

```bash
./viz-latency-test.sh setup        # 수집기·대시보드 시작, 노드 에이전트 연결 확인 (최초 1회)
# 웹 브라우저로 http://<관리 서버>:8095/ 를 열어 화면에 보이게 둔다
./viz-latency-test.sh check        # 시각화 대상 AI반도체 수·상태 수집 주기·시계 오차·대시보드 접속·부하 작업 준비
./viz-latency-test.sh run          # 부하 투입·종료 36회 → 회차별 반영 시간
./viz-latency-test.sh report       # 회차별 값·상태 변화 종류별 최대·평균·95백분위·구간별 평균·판정
```

- **측정하는 동안 대시보드가 화면에 보여야 합니다.** 브라우저 창이 가려지거나 다른 탭으로 바뀌면 브라우저가 그리기를 멈추므로 반영 확인이 나오지 않습니다. `run`은 화면에 표시 중인 대시보드가 없으면 시작하지 않고, 도중에 사라지면 멈춥니다.
- 결과 파일은 `results/{check,run,report}.json`, 수집기 기록은 `logs/collector-events.jsonl`(상태 전이·반영 확인)입니다. `VIZ_EVENTS`를 주면 회차별 측정 결과를 JSON Lines로 바로 남깁니다.
- 시험용 부하 작업(`tools/accel_load.py`): GPU는 PyTorch 행렬 곱(`--backend cuda`), 그 밖의 장치는 계속 연산하는 작업 명령을 일시정지·재개(`--backend command -- <명령>`)합니다. 준비가 끝나면 `READY`, 수준이 적용된 직후 `LEVEL <수준> <시각>`을 냅니다.

### 실제 서버에서 확인할 것

| 항목 | 내용 |
|---|---|
| GPU 상태 수집 | `nvidia-smi --query-gpu=index,pci.bus_id,utilization.gpu,memory.used,memory.total --format=csv,noheader,nounits -lms=500`이 GPU마다 한 줄씩 나오고, `index`가 `conf/cluster.json`의 장치 순서와 맞는지 |
| NPU 상태 수집 | `conf/cluster.json`의 NPU 수집 설정(익스포터 주소 `http://127.0.0.1:6254/metrics`, 지표 `furiosa_npu_core_utilization`)은 **자리표시**입니다. 실제 익스포터 주소·지표 이름·라벨로 바꾸거나 `type: command`로 벤더 CLI의 JSON 출력을 쓰고, 0.5초 주기에 응답하는지 확인 |
| 부하 작업 | GPU에서 `full`일 때 사용률 90% 이상, `light`일 때 10~90%, `off`일 때 10% 미만이 되는지. NPU 부하 작업 명령(`/opt/aipool/bin/npu-infer-loop.sh`)은 **자리표시**이므로 계속 추론을 반복하는 작업(예: MLPerf BERT-Large 오프라인 반복)으로 바꿈 |
| 시각 동기화 | 서버들이 chrony·NTP로 동기화되어 `check`의 시계 오차가 ±50ms 안인지 |
| 다른 작업 | 시험하는 동안 대상 AI반도체를 쓰는 다른 작업이 없는지 (기준 상태가 유휴여야 함) |

## 5. 리허설 (실제 장치 없이)

```bash
dev/rehearsal.sh up        # 수집기·대시보드(8095)와 노드 에이전트 2개(9512·9513)를 가상 장치로 시작
# 웹 브라우저로 http://localhost:8095/ 를 열어 둔다
./viz-latency-test.sh check && ./viz-latency-test.sh run && ./viz-latency-test.sh report
dev/rehearsal.sh down
```

가상 장치는 부하 수준 이력을 사용률 평균 창(GPU 1초, NPU 0.5초 가정)으로 평균하고 조회 지연(40~60ms 가정)만큼 늦은 값을 냅니다(`conf/rehearsal.json`). 수집기·대시보드·시험 도구·웹 브라우저는 실제와 같습니다. 리허설에서는 출력과 대시보드에 "리허설(가상 장치)" 표시가 붙습니다.

2026년 11월 리허설(가상 장치, 상태 변화 36회)에서 반영 시간 최대값은 1.47~1.49초였습니다. 이는 가상 장치의 가정값으로 얻은 리허설 값이며 실제 장치에서 잰 값이 아닙니다.

## 모듈

| 모듈 | 내용 | 라이선스 |
|---|---|---|
| `okestro_viz.telemetry` | 시간 창 집계, 수집 안 됨 표시, 노드 상태 판정, 지속 조건 알림, Prometheus 텍스트 노출 | LGPL-3.0-or-later |
| `okestro_viz.conf` | 설정 파일 읽기, 장치 상태 판정(유휴·사용 중·과부하) | LGPL-3.0-or-later |
| `okestro_viz.sources` | 장치 상태 수집 방식 (nvidia-smi, Prometheus 익스포터, 명령 JSON, 가상 장치) | LGPL-3.0-or-later |
| `okestro_viz.simdev` | 리허설용 가상 AI반도체 | LGPL-3.0-or-later |
| `okestro_viz.agent` | 노드 에이전트 (HTTP 서비스) | AGPL-3.0-or-later |
| `okestro_viz.collector`, `okestro_viz/dashboard.html` | 수집기·대시보드 (HTTP 서비스와 화면) | AGPL-3.0-or-later |
| `viz_test` | 반영 시간 시험 도구 (`setup` · `check` · `run` · `report` · `clean` · `dashboard`) | LGPL-3.0-or-later |
| `tools/accel_load.py` | 시험용 부하 작업 | LGPL-3.0-or-later |
| `okestro-viz`, `okestro-node-agent`, `viz-latency-test.sh`, `dev/rehearsal.sh` | 실행 스크립트 | LGPL-3.0-or-later |

환경 변수: `VIZ_ROOT`(설정 폴더의 상위), `VIZ_CLUSTER_CONF`(클러스터 구성), `VIZ_CONF`(판정 설정), `VIZ_PLAN`(부하 계획), `VIZ_ALERTS`(알림 규칙), `VIZ_RESULTS`(결과 폴더), `VIZ_COLLECTOR`(시험 도구가 볼 수집기 주소).

## 프로그램 등록

2026년 한국저작권위원회 프로그램 등록(저작권자 오케스트로 AGI 주식회사)

| 등록 명칭 | 모듈 |
|---|---|
| AI반도체 자원분해·풀링용 자원 상태 텔레메트리 집계 및 유휴·과부하 상태 판정·알림 모듈 v2.0 | `okestro_viz/telemetry.py` |

## 테스트

```bash
pip install -e ".[dev]"
pytest -q
```

테스트는 가상 장치와 임의 포트의 로컬 서버를 써서 실제 장치 없이 돌아갑니다. 노드 에이전트 2개, 수집기, 화면 대신 반영 확인을 보내는 헤드리스 클라이언트, 시험 도구의 `check` → `run` → `report`를 잇는 종단 시험이 들어 있습니다.

## 라이선스

LGPL-3.0-or-later를 바탕으로 하고, 네트워크 서비스로 동작하는 구성 요소는 네트워크로 쓰는 경우의 조건을 AGPL-3.0-or-later로 보완합니다.

| 파일 | 라이선스 |
|---|---|
| `okestro_viz/agent.py`, `okestro_viz/collector.py`, `okestro_viz/dashboard.html` | AGPL-3.0-or-later ([LICENSES/AGPL-3.0-or-later.txt](LICENSES/AGPL-3.0-or-later.txt)) |
| 그 밖의 모든 파일 | LGPL-3.0-or-later ([COPYING.LESSER](COPYING.LESSER), [COPYING](COPYING)) |

소스 파일의 머리에 `SPDX-License-Identifier`가 적혀 있습니다(설정 JSON 파일은 LGPL-3.0-or-later). 유료 서비스로 활용하려면 별도로 협의해 주세요.

## 사사

이 소프트웨어는 2025년도 정부(과학기술정보통신부)의 재원으로 정보통신기획평가원의 지원을 받아 수행된 연구의 결과물입니다.
(RS-2025-02220502, AI반도체 컴퓨팅 자원분해 및 자원풀링 기술 개발)

---

**English.** Monitoring components for pooled AI accelerators (GPU/NPU). (1) `okestro_viz.telemetry`: windowed aggregation of per-node metrics (avg/max/min/last/count) that marks missing metrics as *not collected* instead of filling them, node state classification (idle/normal/busy/overloaded), sustained-condition alert rules with firing/resolved history, and Prometheus text exposition. (2) A real-time resource-state dashboard: node agents sample accelerators every 0.5 s (nvidia-smi, vendor Prometheus exporters, JSON CLIs or simulated devices) and push to a collector, which classifies device states and streams them to the browser over Server-Sent Events; the page acknowledges each state change after it is painted. (3) `viz_test`: a test harness that toggles load on devices, measures the time from a state change on the node (clock-offset corrected) to the dashboard's paint acknowledgement, and judges the maximum against a 5-second criterion. A rehearsal mode runs the whole path on one machine with simulated devices. Libraries are LGPL-3.0-or-later; the network services (agent, collector, dashboard) are AGPL-3.0-or-later. It is a joint research and development result of the project consortium led by OKESTRO AGI.
