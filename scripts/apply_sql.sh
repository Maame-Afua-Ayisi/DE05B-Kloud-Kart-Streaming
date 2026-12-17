#!/usr/bin/env bash
# Apply every sql/NNN_*.sql in order, inside the db container, over its local
# socket as the database owner. No password is typed, passed or printed.
set -euo pipefail
cd "$(dirname "$0")/.."
export MSYS_NO_PATHCONV=1   # Git Bash on Windows: do not rewrite /opt/... paths
for f in sql/[0-9][0-9][0-9]_*.sql; do
  echo "applying $f"
  docker compose exec -T db sh -c 'psql -v ON_ERROR_STOP=1 -q -U "$POSTGRES_USER" -d "$POSTGRES_DB"' < "$f"
done
echo "schema ok"
