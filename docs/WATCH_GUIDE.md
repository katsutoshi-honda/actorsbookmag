# 「どこで観られる？」ガイド（/watch/）の運用

## 作品を追加する
`data/guide.json` に1作品ずつ追加する。`"status": "published"` にしたものだけがページに出る（`example` は書式見本で非表示）。

| 項目 | 内容 |
|---|---|
| id | 英数字とハイフン（例 `drive-my-car`） |
| title / title_en / director / year | 作品の基本情報 |
| thumbnail | 画像URL（https）。権利のある画像だけ使う |
| note | 本多の紹介文。空欄なら表示しない。AIで下書きしても、事実は必ず自分で確認する |
| services[].name | サービス名（affiliates.json のキーと揃える） |
| services[].type | 見放題／レンタル／購入／無料 |
| services[].url | 公式の作品ページURL |
| services[].affiliate_url | その作品専用のアフィリエイトリンク（ASPが作品単位で発行できる場合のみ） |
| services[].checked_at | 公式ページで配信を確認した日（YYYY-MM-DD） |

## アフィリエイトリンク
- ASPで発行したサービス単位のリンクは `data/affiliates.json` の `affiliate_url` に貼る
- 優先順：作品ごとの `affiliate_url` → サービス単位の `affiliate_url` → 公式URL（通常リンク）
- アフィリエイトリンクには自動で `rel="sponsored"` が付く。ページ上部のPR表記は消さない（ステマ規制対応）

## 確認日の管理
- 配信状況は変わるので、確認日から30日を過ぎると赤字で「要再確認」と表示される
- `python scripts/validate_guide.py` で書式エラーと要再確認の一覧を出せる

## データの出どころ
- 配信状況は各サービスの公式ページを見て確認する
- TMDBのAPI（配信先データ）は、収益化するサイトでは商用ライセンスが必要になるため使っていない
