# SPDX-License-Identifier: LGPL-3.0-or-later
# Copyright (C) 2025-2026 OKESTRO AGI Co., Ltd. (오케스트로 AGI 주식회사)
"""okestro_viz: AI반도체 자원 풀의 자원 상태 텔레메트리 집계·알림과 실시간 자원 상태 시각화.

  telemetry   지표 표본의 시간 창 집계(평균·최대·최소·표본 수·최근값), 수집 경로가 없는 지표는 '수집 안 됨',
              노드 상태 판정(idle·normal·busy·overloaded), 지속 조건 알림 규칙, Prometheus 텍스트 노출

AI반도체 컴퓨팅 자원분해·풀링 플랫폼의 모니터링 구성요소다. 표준 라이브러리만 사용한다.
"""
from .telemetry import (NODE_STATES, NOT_COLLECTED, AlertRule, Sample, TelemetryAggregator, classify_node,
                        render_prometheus)

VERSION = "2.0.0"
__version__ = VERSION
