# SPDX-License-Identifier: LGPL-3.0-or-later
# Copyright (C) 2025-2026 OKESTRO AGI Co., Ltd. (오케스트로 AGI 주식회사)
"""터미널 표 출력 (한글 폭 2칸 처리)."""
import unicodedata


def width(s):
    return sum(2 if unicodedata.east_asian_width(c) in ("W", "F") else 1 for c in str(s))


def pad(s, w, right=False):
    s = str(s)
    gap = max(0, w - width(s))
    return " " * gap + s if right else s + " " * gap


def table(head, rows, right=()):
    """+---+ 테두리 표. right: 오른쪽 정렬할 열 번호."""
    rows = [[str(c) for c in r] for r in rows]
    ws = [max([width(h)] + [width(r[i]) for r in rows]) for i, h in enumerate(head)]
    line = lambda ch: "+" + "+".join(ch * (w + 2) for w in ws) + "+"
    fmt = lambda r: "|" + "|".join(" " + pad(c, ws[i], i in right) + " " for i, c in enumerate(r)) + "|"
    return "\n".join([line("-"), fmt(head), line("=")] + [fmt(r) for r in rows] + [line("-")])


def rule(title, ch="=", n=78):
    return f"{ch * n}\n {title}\n{ch * n}"


def kv(k, v, w=22):
    return f"  {pad(k, w)}: {v}"
