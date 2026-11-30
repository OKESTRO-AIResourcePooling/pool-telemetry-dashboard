# SPDX-License-Identifier: LGPL-3.0-or-later
# Copyright (C) 2025-2026 OKESTRO AGI Co., Ltd. (오케스트로 AGI 주식회사)
"""okestro_viz: AI반도체 자원 풀의 자원 상태 텔레메트리 집계·알림과 실시간 자원 상태 시각화.

  telemetry   지표 표본의 시간 창 집계(평균·최대·최소·표본 수·최근값), 수집 경로가 없는 지표는 '수집 안 됨',
              노드 상태 판정(idle·normal·busy·overloaded), 지속 조건 알림 규칙, Prometheus 텍스트 노출
  conf        설정 파일(conf/*.json) 읽기와 장치 상태 판정(유휴·사용 중·과부하)
  sources     장치 상태 수집 방식: nvidia-smi 연속 조회, Prometheus 익스포터, 명령(JSON 출력), 가상 장치
  simdev      리허설용 가상 AI반도체 (부하 수준 이력의 시간 창 평균으로 사용률을 만든다)
  agent       노드 에이전트: 장치 상태를 짧은 주기(기본 0.5초)로 수집해 수집기로 바로 보냄, /metrics, 시험용 부하 제어
  collector   수집기·대시보드: 상태 판정(유휴·사용 중·과부하) → 대시보드로 즉시 전송(SSE), 화면 반영 확인 기록, /metrics

AI반도체 컴퓨팅 자원분해·풀링 플랫폼의 모니터링 구성요소다. 표준 라이브러리만 사용한다.
"""
from .telemetry import (NODE_STATES, NOT_COLLECTED, AlertRule, Sample, TelemetryAggregator, classify_node,
                        render_prometheus)

VERSION = "2.0.0"
__version__ = VERSION
