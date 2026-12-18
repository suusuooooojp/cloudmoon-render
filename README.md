# CloudMoon Standalone (Render)

[Maka](https://github.com/suusuooooojp/Maka) から CloudMoon（`cloudmoon_proxy.py`）のみを抽出し、Render 上で単体動作するように構成したリポジトリです。

## Render へのデプロイ手順

1. Render で **New + → Web Service**（または **Blueprint** で `render.yaml` を指定）を選択し、このリポジトリを接続します。
2. 設定:
   - **Runtime**: Python 3
   - **Build Command**: `pip install -r requirements.txt`
   - **Start Command**: `uvicorn app:app --host 0.0.0.0 --port $PORT --ws websockets`
   - **Health Check Path**: `/health`
3. デプロイ後、ルート URL（`/`）にアクセスすると自動的に `/cloudmoon/` へリダイレクトされます。
