#!/usr/bin/env bash
# SPDX-License-Identifier: LGPL-3.0-or-later
# Copyright (C) 2025-2026 OKESTRO AGI Co., Ltd. (오케스트로 AGI 주식회사)
# 리허설 환경 (실제 AI반도체 서버 없이 이 PC에서)
#   수집기·대시보드(8095)와 노드 에이전트 2개(9512·9513)를 가상 장치(conf/rehearsal.json 가정값)로 띄운다.
#   up 은 conf/env.local 에 리허설용 클러스터 구성(conf/cluster.rehearsal.json)을 적어 두므로,
#   그동안 ./viz-latency-test.sh check·run·report 가 리허설 환경을 대상으로 돈다. down 은 이 파일을 지운다.
#
#   dev/rehearsal.sh up       수집기·대시보드와 노드 에이전트 시작
#   dev/rehearsal.sh down     모두 종료
#   dev/rehearsal.sh status   실행 상태
set -euo pipefail
cd "$(dirname "$0")/.."
NODES="pool-gpu-npu-01 pool-gpu-01"
case "${1:-}" in
  up)
    if [ -f conf/env.local ] && ! grep -q 'cluster.rehearsal.json' conf/env.local; then
      echo "conf/env.local 이 이미 있습니다 (리허설용이 아님). 옮긴 뒤 다시 실행하세요."; exit 1
    fi
    printf '# dev/rehearsal.sh 가 만든 리허설용 설정 (down 때 지움)\nexport VIZ_CLUSTER_CONF=conf/cluster.rehearsal.json\n' > conf/env.local
    ./okestro-viz restart
    for n in $NODES; do ./okestro-node-agent stop "$n" >/dev/null || true; ./okestro-node-agent start "$n"; done
    echo "대시보드: http://localhost:8095/  (웹 브라우저로 열어 화면에 보이게 둔 뒤 ./viz-latency-test.sh check → run → report)" ;;
  down)
    [ -f conf/env.local ] && . conf/env.local
    for n in $NODES; do ./okestro-node-agent stop "$n" || true; done
    ./okestro-viz stop
    if [ -f conf/env.local ] && grep -q 'cluster.rehearsal.json' conf/env.local; then rm -f conf/env.local; fi ;;
  status)
    ./okestro-viz status || true
    for n in $NODES; do ./okestro-node-agent status "$n" || true; done ;;
  *) sed -n '4,12p' "$0" | sed 's/^# \{0,1\}//'; exit 1 ;;
esac
