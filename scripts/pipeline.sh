#!/usr/bin/env bash
# Make-free wrapper: ./scripts/pipeline.sh {up|job|logs|produce|query|down} [producer args...]
set -euo pipefail
cd "$(dirname "$0")/.."
cmd="${1:-}"; shift || true
case "$cmd" in
  up)      docker compose up -d kafka postgres kafka-init ;;
  job)     docker compose --profile job up -d --build spark ;;
  logs)    docker compose --profile job logs -f spark ;;
  produce) [ $# -eq 0 ] && set -- --events 5000 --rate 100
           docker compose --profile produce run --rm --build producer "$@" ;;
  query)   docker compose exec -T postgres psql -U pipeline -d events -f - < sql/queries.sql ;;
  down)    docker compose --profile job --profile produce down -v ;;
  *) echo "usage: $0 {up|job|logs|produce|query|down} [producer args]"; exit 1 ;;
esac
