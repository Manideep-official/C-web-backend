#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")"

if ! command -v docker >/dev/null 2>&1; then
  echo "Error: docker is not installed."
  exit 1
fi

if [ ! -f .env ]; then
  cp .env.example .env
  echo "Created .env from .env.example. Edit .env with your PUBLIC_URL and CORS_ORIGIN."
fi

mkdir -p data uploads

docker compose up -d --build
echo "Backend deployed. Checking health..."
sleep 3
curl -fsS http://127.0.0.1:${PORT:-3000}/health && echo ""
