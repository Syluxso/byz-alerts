#!/bin/bash
set -euo pipefail
export PORT="${PORT:-8106}"
export BIND="${BIND:-127.0.0.1}"
export IAM_JWKS_URL="${IAM_JWKS_URL:-https://iam.byzantineapp.dev/.well-known/jwks.json}"
export DB_URL="${DB_URL:-postgres://db:db@127.0.0.1:5439/alerts?sslmode=disable}"

exec /opt/services/byz-alerts/byz-alerts
