#!/usr/bin/env python3
"""data/guide.json のチェック。
- 必須項目・URL形式の検証（エラーは終了コード1）
- 確認日が30日以上前の配信情報を一覧表示（警告のみ）

使い方: python scripts/validate_guide.py
"""
from __future__ import annotations

import json
import sys
from datetime import date, datetime
from pathlib import Path

GUIDE = Path("data/guide.json")
STALE_DAYS = 30
TYPES = {"見放題", "レンタル", "購入", "無料"}


def main() -> int:
    data = json.loads(GUIDE.read_text(encoding="utf-8"))
    errors: list[str] = []
    stale: list[str] = []
    ids = set()
    today = date.today()

    for i, g in enumerate(data):
        label = g.get("id") or f"#{i}"
        if g.get("id") in ids:
            errors.append(f"{label}: id が重複")
        ids.add(g.get("id"))
        for key in ("id", "title", "status"):
            if not g.get(key):
                errors.append(f"{label}: {key} が空")
        if g.get("status") not in ("draft", "published"):
            errors.append(f"{label}: status は draft か published")
        if g.get("status") != "published":
            continue
        for s in g.get("services", []):
            name = s.get("name") or "?"
            for key in ("url", "affiliate_url"):
                if s.get(key) and not str(s[key]).startswith("https://"):
                    errors.append(f"{label}/{name}: {key} は https:// で始める")
            if s.get("type") and s["type"] not in TYPES:
                errors.append(f"{label}/{name}: type は {sorted(TYPES)} のどれか")
            try:
                checked = datetime.strptime(s.get("checked_at", ""), "%Y-%m-%d").date()
                if (today - checked).days > STALE_DAYS:
                    stale.append(f"{g['title']} / {name}（確認日 {checked}）")
            except ValueError:
                errors.append(f"{label}/{name}: checked_at は YYYY-MM-DD")

    published = sum(1 for g in data if g.get("status") == "published")
    print(f"公開 {published} 件 / 全 {len(data)} 件")
    if stale:
        print(f"\n要再確認（{STALE_DAYS}日以上前）:")
        for line in stale:
            print("  - " + line)
    if errors:
        print("\nエラー:")
        for line in errors:
            print("  - " + line)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
