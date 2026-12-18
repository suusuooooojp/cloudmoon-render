# CloudMoon Standalone (Render)

[Maka](https://github.com/suusuooooojp/Maka) から CloudMoon（`cloudmoon_proxy.py`）および統計計測（`current_activity.py` / `activity_proxy.py` / `activity_persistence_proxy.py` / `turso_db.py`）を抽出し、Render 上で単体動作するように構成したリポジトリです。

## Render へのデプロイ手順

1. Render で **New + → Web Service**（または **Blueprint** で `render.yaml` を指定）を選択し、このリポジトリを接続します。
2. 設定:
   - **Runtime**: Python 3
   - **Build Command**: `pip install -r requirements.txt`
   - **Start Command**: `uvicorn app:app --host 0.0.0.0 --port $PORT --ws websockets`
   - **Health Check Path**: `/health`
3. **統計の連携（任意・環境変数）**:
   - **Turso DB 同期**: Maka と同じ `TURSO_DATABASE_URL` / `TURSO_AUTH_TOKEN` を設定すると、マルチ Render 同期で CloudMoon の同時接続数・アクセス数が Maka の統計ダッシュボードへ反映されます。
   - **Render サーバー経由転送**: `STATS_UPSTREAM_URL`（例: `https://your-maka.onrender.com`）を設定すると、`/activity/heartbeat` を上流 Render サーバーへも非同期転送します。
   - 未設定の場合でも、`cloudmoon-render` 自身の `/activity/stats` / `/activity/snapshot` / `/activity/stream` で統計を確認できます。
4. デプロイ後、ルート URL（`/`）にアクセスすると自動的に `/cloudmoon/` へリダイレクトされます。
