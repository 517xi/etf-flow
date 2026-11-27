#!/usr/bin/env python
# -*- coding: utf-8 -*-
"""把 data/patch/*.json（{日期: 万份}）合并进 data/panel_shares.json。

深交所按 IP 限流时，个别 ETF 的份额序列抓不全，可用 iFinD 等备用渠道补齐后
放到 data/patch/{代码}.json，再执行本脚本 + `etf_pipeline.py --offline`。
"""
import json
import sys
from pathlib import Path

if hasattr(sys.stdout, "reconfigure"):
    sys.stdout.reconfigure(encoding="utf-8")

ROOT = Path(__file__).resolve().parent.parent
PATCH = ROOT / "data" / "patch"
PANEL = ROOT / "data" / "panel_shares.json"


def main() -> None:
    if not PATCH.exists():
        print(f"没有 {PATCH} 目录")
        return
    panel = json.loads(PANEL.read_text("utf-8")) if PANEL.exists() else {}
    total = 0
    for f in sorted(PATCH.glob("*.json")):
        if f.name.startswith("raw_"):
            continue
        code = f.stem
        data = json.loads(f.read_text("utf-8"))
        pane = panel.setdefault(code, {})
        added = 0
        for d, v in data.items():
            if d not in pane and v:
                pane[d] = float(v)
                added += 1
        total += added
        print(f"{code}: 补入 {added} 天，累计 {len(pane)} 天 "
              f"({min(pane)} ~ {max(pane)})")
    out = {k: {d: pane[d] for d in sorted(pane)} for k, pane in panel.items()}
    PANEL.write_text(json.dumps(out, ensure_ascii=False, separators=(",", ":")), "utf-8")
    print(f"合计补入 {total} 条；面板 {len(out)} 只 ETF")


if __name__ == "__main__":
    main()
