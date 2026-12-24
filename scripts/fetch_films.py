#!/usr/bin/env python3
"""Fetch film listings from MUBI and U-NEXT daily.
Auto-generates Japanese cinephile comments via Anthropic API.

Sources:
  MUBI  : https://mubi.com/en/jp/showing
  U-NEXT: https://video.unext.jp/browse/feature/JFETMAN0006

Scoring:
  1. 日本映画                +5  (製作国が日本)
  2. 日本語字幕/吹替あり     +3  (U-NEXTソース)
  3. 映画祭受賞              +4  (カンヌ/ベルリン/ヴェネチア等)
  4. 注目監督               +3  (濱口竜介/是枝裕和/黒沢清/三宅唱/西川美和/河瀬直美等)
  5. 問題監督               除外 (園子温等)
  6. 製作年ボーナス          +0.5 (2024年以降)
"""
from __future__ import annotations

import json
import os
import re
import sys
import time
from datetime import datetime, timezone, timedelta
from pathlib import Path

import anthropic
import requests
from bs4 import BeautifulSoup

OUTPUT_PATH = Path("data/films.json")
# ソースごとの最大掲載数。MUBIは一覧が200件超あるので絞って使う。
MAX_FILMS_PER_SOURCE = 24
CLAUDE_MODEL = "claude-haiku-4-5-20251001"

# MUBI: __NEXT_DATA__ scraping
MUBI_URL = "https://mubi.com/en/jp/showing"
COMMON_UA = (
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/122.0.0.0 Safari/537.36"
)

MUBI_HEADERS = {
    "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
    "Accept-Language": "ja,en-US;q=0.9,en;q=0.8",
    "User-Agent": "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/122.0.0.0 Safari/537.36",
}

# U-NEXT: HTML scraping
# 旧: /browse/feature/JFETMAN0006 は全ジャンルの新着で、舞台中継・バラエティ・
# TVドラマが大半を占めていたためシネフィル向けには使えない。映画ジャンル配下の
# フィードに限定する。
UNEXT_FEEDS = [
    ("洋画 新規入荷", "https://video.unext.jp/browse/genre/MNU0013135/MNU0013162"),
    ("洋画 クラシック", "https://video.unext.jp/browse/genre/MNU0013135/MNU0013178"),
]
UNEXT_URL = UNEXT_FEEDS[0][1]
UNEXT_HEADERS = {
    "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
    "Accept-Language": "ja,en-US;q=0.9,en;q=0.8",
    "User-Agent": "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/122.0.0.0 Safari/537.36",
}

FESTIVAL_KEYWORDS = [
    "cannes", "berlin", "venice", "sundance", "toronto", "rotterdam",
    "locarno", "カンヌ", "ベルリン", "ヴェネチア", "ヴェニス", "サンダンス",
    "トロント", "ロカルノ", "tiff", "東京国際映画祭", "国際映画祭",
    "award", "prize", "受賞", "グランプリ", "パルム・ドール", "金熊賞",
    "銀熊賞", "golden lion", "palme d'or", "golden bear", "silver bear",
]

ARTHOUSE_DIRECTORS = [
    "濱口竜介", "是枝裕和", "黒沢清", "三宅唱", "西川美和", "河瀬直美",
    "塚本晋也", "深田晃司", "石井裕也", "大森立嗣",
    "ゴダール", "タルコフスキー", "ハネケ", "ケン・ローチ",
    "アビチャッポン", "ウォン・カーウァイ", "ホウーシャオシェン",
    "ジャ・ジャンクー", "ポンージュノ", "パク・チャヌク",
    "kore-eda", "kurosawa", "hamaguchi", "miyake", "nishikawa",
]

EXCLUDED_DIRECTORS = ["園子温", "sono sion", "sono, sion"]

COUNTRY_FLAGS = {
    "japan": "🇯🇵", "japanese": "🇯🇵", "日本": "🇯🇵",
    "france": "🇫🇷", "french": "🇫🇷", "フランス": "🇫🇷",
    "south korea": "🇰🇷", "korea": "🇰🇷", "韓国": "🇰🇷",
    "italy": "🇮🇹", "italian": "🇮🇹", "イタリア": "🇮🇹",
    "germany": "🇩🇪", "german": "🇩🇪", "ドイツ": "🇩🇪",
    "united kingdom": "🇬🇧", "uk": "🇬🇧", "britain": "🇬🇧", "イギリス": "🇬🇧",
    "united states": "🇺🇸", "usa": "🇺🇸", "アメリカ": "🇺🇸",
    "china": "🇨🇳", "chinese": "🇨🇳", "中国": "🇨🇳",
    "taiwan": "🇹🇼", "taiwanese": "🇹🇼", "台湾": "🇹🇼",
    "iran": "🇮🇷", "iranian": "🇮🇷", "イラン": "🇮🇷",
    "romania": "🇷🇴", "ルーマニア": "🇷🇴",
    "poland": "🇵🇱", "polish": "🇵🇱", "ポーランド": "🇵🇱",
    "denmark": "🇩🇰", "danish": "🇩🇰", "デンマーク": "🇩🇰",
    "sweden": "🇸🇪", "swedish": "🇸🇪", "スウェーデン": "🇸🇪",
    "spain": "🇪🇸", "spanish": "🇪🇸", "スペイン": "🇪🇸",
    "brazil": "🇧🇷", "brazilian": "🇧🇷", "ブラジル": "🇧🇷",
    "thailand": "🇹🇭", "thai": "🇹🇭", "タイ": "🇹🇭",
    "argentina": "🆦🇷", "アルゼンチン": "🇦🇷",
    "mexico": "🇲🇽", "mexican": "🇲🇽", "メキシコ": "🇲🇽",
    "india": "🇮🇳", "indian": "🇮🇳", "インド": "🇮🇳",
    "russia": "🇷🇺", "russian": "🇷🇺", "ロシア": "🇷🇺",
    "austria": "🇦🇹", "austrian": "🇦🇹", "オーストリア": "🇦🇹",
    "belgium": "🇧🇪", "belgian": "🇧🇪", "ベルギー": "🇧🇪",
    "turkey": "🇹🇷", "turkish": "🇹🇷", "トルコ": "🇹🇷",
    "israel": "🇮🇱", "israeli": "🇮🇱", "イスラエル": "🇮🇱",
    "portugal": "🇵🇹", "portuguese": "🇵🇹", "ポルトガル": "🇵🇹",
    "greece": "🇬🇷", "greek": "🇬🇷", "ギリシャ": "🇬🇷",
    "hungary": "🇭🇺", "hungarian": "🇭🇺", "ハンガリー": "🇭🇺",
    "czech": "🇨🇿", "チェコ": "🇨🇿",
    "hong kong": "🇭🇰", "香港": "🇭🇰",
    "philippines": "🇵🇭", "フィリピン": "🇵🇭",
    "indonesia": "🇮🇩", "インドネシア": "🇮🇩",
    "vietnam": "🇻🇳", "ベトナム": "🇻🇳",
}


def get_country_flag(country: str) -> str:
    if not country:
        return ""
    c = country.lower().strip()
    for key, flag in COUNTRY_FLAGS.items():
        if key in c:
            return flag
    return ""


# ---------------------------------------------------------------------------
# シネフィル向けフィルタ
# U-NEXTの新着フィードは舞台中継・バラエティ・TVシリーズが大半を占めるため、
# 映画以外の形式をタイトルで落とす。MUBI側は元から映画のみなので素通りする。
# ---------------------------------------------------------------------------
NON_CINEMA_PATTERNS = [
    r"^舞台[「『]", r"ミュージカル", r"朗読劇", r"公演", r"ライブ|LIVE TOUR|ライヴ",
    r"コンサート", r"ツアー\s*20\d{2}", r"総選挙", r"芸人", r"お笑い",
    r"バラエティ", r"密着ドキュメント?番組", r"第\d+話", r"シーズン\s*\d+",
    r"SEASON\s*\d+", r"\d+(st|nd|rd|th)\s*Season", r"\bS\d+\b",
    r"アニメ\s*第", r"TVシリーズ", r"異世界", r"転生",
    r"特番", r"スペシャルドラマ", r"ドラマ\s*[「『]",
]
_NON_CINEMA_RE = re.compile("|".join(NON_CINEMA_PATTERNS), re.IGNORECASE)


# 作品ではなくブランド/チャンネルの枠がカードとして混ざることがある
NON_WORK_TITLES = {"Universal+", "U-NEXT", "NHKオンデマンド", "SPOTV NOW"}


def is_cinema(film: dict) -> bool:
    """映画として扱えるかどうか。落とす理由がはっきりしているものだけ落とす。"""
    if film.get("source") == "MUBI":
        return True
    title = (film.get("title") or "").strip()
    if not title or title in NON_WORK_TITLES:
        return False
    if _NON_CINEMA_RE.search(title):
        return False
    return True


def score_film(film: dict) -> float:
    score = 0.0
    country = (film.get("country") or "").lower()
    director = (film.get("director") or "").lower()
    synopsis = (film.get("synopsis") or "").lower()
    year = film.get("year") or 0
    text = f"{synopsis} {director}"

    for excl in EXCLUDED_DIRECTORS:
        if excl.lower() in director:
            return -999.0

    if any(k in country for k in ("japan", "日本", "japanese")):
        score += 5.0

    if film.get("source") == "U-NEXT":
        score += 3.0

    if any(kw in text for kw in FESTIVAL_KEYWORDS):
        score += 4.0

    for kw in ARTHOUSE_DIRECTORS:
        if kw.lower() in director:
            score += 3.0
            break

    if year >= 2024:
        score += 0.5
    elif year >= 2022:
        score += 0.3

    if film.get("director"):
        score += 0.2

    return round(score, 1)


def generate_comment(film: dict, client: anthropic.Anthropic) -> str:
    lines = []
    if film.get("title"):
        lines.append(f"タイトル: {film['title']}")
    if film.get("year"):
        lines.append(f"製作年: {film['year']}")
    if film.get("director"):
        lines.append(f"監督: {film['director']}")
    if film.get("country"):
        lines.append(f"製作国: {film['country']}")
    if film.get("synopsis"):
        lines.append(f"作品概要: {film['synopsis']}")
    film_info = "\n".join(lines)

    prompt = f"""あなたは日本のシネフィル向け映画メディアの編集者です。
以下の作品について、いま観るべき理由を2〜3文の日本語で書いてください。

絶対的な制約（破ると掲載できません）:
- 下の「作品情報」に書かれていない事実を書かない。
- 映画祭の受賞歴・出品歴は、作品情報に明記されている場合だけ書く。推測で「カンヌ受賞」等と書かない。
- あらすじが与えられていない場合、物語の内容に踏み込まない。
- 監督の過去作に触れるのは、その監督の作品を確実に知っている場合だけ。曖昧なら触れない。
- 事実で埋められない場合は、無理に埋めずに短く終える。書くことがなければ NO_COMMENT とだけ出力する。

文体:
- 「この映画は〜」「〜という作品」などの平凡な書き出しを避ける。
- 宣伝文句ではなく、批評の言葉で書く。
- コメント本文のみを出力する（前置き・見出し不要）。

作品情報:
{film_info}

コメント:"""

    resp = client.messages.create(
        model=CLAUDE_MODEL,
        max_tokens=300,
        messages=[{"role": "user", "content": prompt}],
    )
    text = resp.content[0].text.strip()
    if "NO_COMMENT" in text:
        return ""
    return text


def _browser_collect(url: str, extractor_js: str, wait_selector: str,
                     scrolls: int = 8, label: str = "") -> list[dict]:
    """共通: Playwrightでページを開き、遅延ロードをスクロールで出し切ってからJSで抽出する。

    networkidleは解析系の常時通信で発火しないサイトが多いため使わない。
    domcontentloaded → 目印セレクタ待ち → スクロール、の順で待つ。
    """
    try:
        from playwright.sync_api import sync_playwright
    except ImportError:
        print(f"  [{label}] playwright not installed — skipping", file=sys.stderr)
        return []

    print(f"  [{label}] Fetching {url} (headless browser)")
    try:
        with sync_playwright() as p:
            browser = p.chromium.launch(headless=True)
            page = browser.new_page(
                user_agent=COMMON_UA,
                viewport={"width": 1440, "height": 1000},
                locale="ja-JP",
            )
            page.goto(url, wait_until="domcontentloaded", timeout=60000)
            try:
                page.wait_for_selector(wait_selector, timeout=30000)
            except Exception:
                print(f"  [{label}] wait_for_selector miss: {wait_selector}", file=sys.stderr)
            for _ in range(scrolls):
                page.mouse.wheel(0, 2000)
                page.wait_for_timeout(700)
            page.wait_for_timeout(1500)
            items = page.evaluate(extractor_js)
            browser.close()
    except Exception as e:
        print(f"  [{label}] Playwright error: {e}", file=sys.stderr)
        return []

    if not isinstance(items, list):
        return []
    print(f"  [{label}] {len(items)} raw entries")
    return items


MUBI_EXTRACT_JS = r"""
() => {
  const out = [];
  const seen = new Set();
  for (const a of document.querySelectorAll("a[href*='/films/']")) {
    const href = a.getAttribute('href') || '';
    const m = href.match(/\/films\/([^\/?#]+)/);
    if (!m) continue;
    const slug = m[1];
    if (seen.has(slug)) continue;
    // カード本体を祖先から探す（emotionのクラス名はハッシュで不安定なので構造で辿る）
    let card = a;
    for (let i = 0; i < 6 && card.parentElement; i++) {
      card = card.parentElement;
      if (card.querySelector('[data-testid="director-and-year"]')) break;
    }
    const meta = card.querySelector('[data-testid="director-and-year"]');
    if (!meta) continue;
    const img = card.querySelector('h3 img') || card.querySelector('img');
    const title = img && img.alt ? img.alt.trim() : '';
    if (!title) continue;
    const spans = [...meta.querySelectorAll('span')].map(s => s.textContent.trim());
    const yearSpan = spans.find(s => /^(19|20)\d{2}$/.test(s)) || '';
    const director = spans.length ? spans[0] : '';
    const country = spans.length > 2 ? spans[1] : '';
    seen.add(slug);
    out.push({
      slug,
      title,
      director,
      country,
      year: yearSpan ? parseInt(yearSpan, 10) : null,
      thumbnail: img ? (img.getAttribute('src') || '') : '',
      path: href,
    });
  }
  return out;
}
"""


def fetch_mubi_films() -> list[dict]:
    """MUBI『上映中』をDOMから取得。

    2026年末の時点で __NEXT_DATA__ の pageProps には marqueeFilm しか載らなくなり、
    一覧はクライアント側で描画される。よってDOM経由に変更した。
    """
    raw = _browser_collect(
        MUBI_URL,
        MUBI_EXTRACT_JS,
        wait_selector="a[href*='/films/']",
        scrolls=10,
        label="MUBI",
    )

    films = []
    now = _now()
    for item in raw:
        title = (item.get("title") or "").strip()
        if not title:
            continue
        slug = item.get("slug") or ""
        path = item.get("path") or f"/en/jp/films/{slug}"
        country = (item.get("country") or "").strip()
        films.append({
            "id": f"mubi_{slug}",
            "title": title,
            "year": item.get("year"),
            "director": (item.get("director") or "").strip(),
            "country": country,
            "country_flag": get_country_flag(country),
            "synopsis": "",
            "thumbnail": item.get("thumbnail") or "",
            "url": f"https://mubi.com{path}" if path.startswith("/") else path,
            "source": "MUBI",
            "expires_at": "",
            "fetched_at": now,
        })

    print(f"  [MUBI] {len(films)} films after parse")
    return films


UNEXT_EXTRACT_JS = r"""
() => {
  const out = [];
  const seen = new Set();
  for (const a of document.querySelectorAll("a[href*='/title/']")) {
    const href = a.getAttribute('href') || '';
    const m = href.match(/\/title\/(SID\d+)/);
    if (!m) continue;
    const sid = m[1];
    if (seen.has(sid)) continue;
    const img = a.querySelector('img');
    // innerTextは "New" / 価格 / "字・吹" が混ざるので、画像のaltを第一候補にする
    let title = img && img.alt ? img.alt.trim() : '';
    if (!title) {
      const h = a.querySelector('h3, h2, [class*="title"]');
      title = h ? h.textContent.trim() : '';
    }
    if (!title) continue;
    const txt = a.innerText || '';
    seen.add(sid);
    out.push({
      sid,
      title,
      thumbnail: img ? (img.getAttribute('src') || img.getAttribute('data-src') || '') : '',
      paid: /円/.test(txt),
      blurb: txt.split('\n').filter(l => l.length > 20)[0] || '',
    });
  }
  return out;
}
"""


def fetch_unext_films() -> list[dict]:
    """U-NEXTの映画ジャンルの各フィードをDOMから取得。

    旧実装は wait_until="networkidle" で必ず30秒タイムアウトし、
    毎朝0件のまま success 扱いで終わっていた。待ち方を変えて解消。
    """
    raw: list[dict] = []
    seen_sid: set[str] = set()
    for feed_name, feed_url in UNEXT_FEEDS:
        got = _browser_collect(
            feed_url,
            UNEXT_EXTRACT_JS,
            wait_selector="a[href*='/title/']",
            scrolls=12,
            label=f"U-NEXT/{feed_name}",
        )
        for item in got:
            sid = item.get("sid")
            if sid and sid not in seen_sid:
                seen_sid.add(sid)
                item["feed"] = feed_name
                raw.append(item)
        time.sleep(1)

    films = []
    now = _now()
    try:
        fetched = datetime.fromisoformat(now.replace("Z", "+00:00"))
        expires_at = (fetched + timedelta(days=30)).isoformat()
    except Exception:
        expires_at = ""

    for item in raw:
        title = re.sub(r"^New\s*", "", item.get("title") or "", flags=re.IGNORECASE).strip()
        if not title:
            continue
        sid = item.get("sid")
        thumbnail = item.get("thumbnail") or ""
        if thumbnail.startswith("//"):
            thumbnail = "https:" + thumbnail
        films.append({
            "id": f"unext_{sid}",
            "title": title,
            "year": None,
            "director": "",
            "country": "",
            "country_flag": "",
            "synopsis": item.get("blurb") or "",
            "thumbnail": thumbnail,
            "url": f"https://video.unext.jp/title/{sid}",
            "source": "U-NEXT",
            "paid": bool(item.get("paid")),
            "expires_at": expires_at,
            "fetched_at": now,
        })

    print(f"  [U-NEXT] {len(films)} films after parse")
    return films


def _now() -> str:
    return datetime.now(timezone.utc).isoformat()


def main() -> None:
    OUTPUT_PATH.parent.mkdir(parents=True, exist_ok=True)

    api_key = os.environ.get("ANTHROPIC_API_KEY")
    if api_key:
        claude_client = anthropic.Anthropic(api_key=api_key)
        print(f"Claude API ready (model: {CLAUDE_MODEL})")
    else:
        claude_client = None
        print("Warning: ANTHROPIC_API_KEY not set — comment generation skipped", file=sys.stderr)

    existing: list[dict] = []
    if OUTPUT_PATH.exists():
        try:
            existing = json.loads(OUTPUT_PATH.read_text(encoding="utf-8"))
        except json.JSONDecodeError:
            pass
    existing_by_id: dict[str, dict] = {f["id"]: f for f in existing if f.get("id")}

    print("\n[1/2] Fetching MUBI...")
    mubi = fetch_mubi_films()
    print(f" → {len(mubi)} films\n")
    time.sleep(2)

    print("[2/2] Fetching U-NEXT...")
    unext = fetch_unext_films()
    print(f" → {len(unext)} films\n")

    fresh = mubi + unext

    # 映画以外（舞台中継・バラエティ・TVシリーズ）をここで落とす
    before = len(fresh)
    fresh = [f for f in fresh if is_cinema(f)]
    if before != len(fresh):
        print(f"Filtered out {before - len(fresh)} non-cinema entries")

    for film in fresh:
        prev = existing_by_id.get(film["id"])
        if prev:
            if prev.get("comment") and not film.get("comment"):
                film["comment"] = prev["comment"]
            for field in ("director", "country", "country_flag", "year", "synopsis"):
                if not film.get(field) and prev.get(field):
                    film[field] = prev[field]
            if not film.get("country_flag") and film.get("country"):
                film["country_flag"] = get_country_flag(film["country"])

    for film in fresh:
        film["score"] = score_film(film)

    fresh = [f for f in fresh if f.get("score", 0) > -999]
    fresh.sort(key=lambda f: f.get("score", 0), reverse=True)

    if fresh:
        print(f"Score range: {fresh[0]['score']} (top) → {fresh[-1]['score']} (bottom)")

    # ソースごとに上位 MAX_FILMS_PER_SOURCE 件へ。スコア順は維持する。
    capped: list[dict] = []
    per_source: dict[str, int] = {}
    for f in fresh:
        src = f.get("source") or "?"
        if per_source.get(src, 0) >= MAX_FILMS_PER_SOURCE:
            continue
        per_source[src] = per_source.get(src, 0) + 1
        capped.append(f)
    fresh = capped

    if claude_client:
        # 監督もあらすじも無い作品は、書けば憶測になるのでコメントを付けない
        needs_comment = [
            f for f in fresh
            if not f.get("comment") and (f.get("director") or f.get("synopsis"))
        ]
        already_done = len(fresh) - len(needs_comment)
        print(f"\nComment generation: {len(needs_comment)} new / {already_done} already done")
        for i, film in enumerate(needs_comment, 1):
            try:
                film["comment"] = generate_comment(film, claude_client)
                print(f"  [{i}/{len(needs_comment)}] {film['title']}")
            except Exception as e:
                print(f"  [{i}/{len(needs_comment)}] {film['title']}: {e}", file=sys.stderr)
                film["comment"] = ""
            time.sleep(0.5)

    OUTPUT_PATH.write_text(
        json.dumps(fresh, ensure_ascii=False, indent=2),
        encoding="utf-8",
    )
    print(f"\nSaved {len(fresh)} films → {OUTPUT_PATH}")
    mubi_count = sum(1 for f in fresh if f.get("source") == "MUBI")
    unext_count = sum(1 for f in fresh if f.get("source") == "U-NEXT")
    print(f"  MUBI: {mubi_count}  U-NEXT: {unext_count}")


if __name__ == "__main__":
    main()
