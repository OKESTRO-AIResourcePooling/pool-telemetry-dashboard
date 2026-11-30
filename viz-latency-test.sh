#!/usr/bin/env bash
# SPDX-License-Identifier: LGPL-3.0-or-later
# Copyright (C) 2025-2026 OKESTRO AGI Co., Ltd. (오케스트로 AGI 주식회사)
# 실시간 자원 상태 시각화 반영 시간 시험 도구
#   AI반도체(GPU·NPU)에 부하 작업을 투입·종료해 상태 변화를 반복해서 일으키고, 그 변화가 자원 상태 시각화 대시보드에
#   표시되기까지 걸린 시간(상태 변화 발생 시각 → 대시보드 화면 반영 확인 시각)을 회차별로 재서 최대값으로 판정한다.
#
# 사용법
#   ./viz-latency-test.sh setup       실행 환경 구성 (수집기·대시보드 시작, 노드 에이전트 연결 확인. 최초 1회)
#   ./viz-latency-test.sh check       시각화 대상 AI반도체 수·상태 수집 주기·대시보드 접속·시계 오차 확인
#   ./viz-latency-test.sh run         부하 투입·종료 반복 → 회차별 대시보드 반영 시간 측정 (대시보드를 웹 브라우저에 열어 둔 상태에서)
#   ./viz-latency-test.sh report      회차별 반영 시간과 최대값 확인 및 판정
#   ./viz-latency-test.sh all         check → run → report 일괄 실행
#   ./viz-latency-test.sh clean       부하 작업 해제와 결과 파일 삭제
set -euo pipefail
cd "$(dirname "$0")"
[ -f conf/env.local ] && . conf/env.local      # 리허설용 설정 (있을 때만)
PY=python3
usage() { sed -n '8,14p' "$0" | sed 's/^# \{0,1\}//'; exit 1; }
case "${1:-}" in
  setup)    ./okestro-viz restart; "$PY" -m viz_test setup ;;
  check)    "$PY" -m viz_test check ;;
  run)      "$PY" -m viz_test run ;;
  report)   "$PY" -m viz_test report ;;
  all)      "$PY" -m viz_test check && "$PY" -m viz_test run && "$PY" -m viz_test report ;;
  clean)    "$PY" -m viz_test clean ;;
  *) usage ;;
esac
