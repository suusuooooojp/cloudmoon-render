# cloudmoon-render

CloudMoon単体 + 統計のRender用リポジトリ

## しくみ

```text
ブラウザ
  → /cloudmoon/ (CloudMoon本体)
  → /activity/heartbeat → Renderサーバー内統計記録 → 他Render / Hubへ自動同期
```

`TURSO_DATABASE_URL` / `TURSO_AUTH_TOKEN` なしでも、`/activity/sync` 経由で自動同期される。

## Renderデプロイ

```text
Build Command : pip install -r requirements.txt
Start Command : uvicorn app:app --host 0.0.0.0 --port $PORT --ws websockets
Health Check  : /health
```

- `/` → `/cloudmoon/` にリダイレクト
- `/activity/stats` → 統計JSON確認
- 別のRenderへ直接ハートビートも飛ばしたい場合だけ環境変数 `STATS_UPSTREAM_URL` を設定
