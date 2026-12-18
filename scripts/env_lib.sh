# Sourced by the start_*.sh scripts: read settings from .env without printing them.
# Run from the repo root (the callers cd there first).

envval() {   # value of KEY in .env, optional quotes stripped; empty if the key is absent
  { grep -E "^$1=" .env 2>/dev/null || true; } | tail -1 | cut -d= -f2- | sed -e 's/^"\(.*\)"$/\1/' -e "s/^'\(.*\)'$/\1/"
}

load_pg_env() {   # export the PG* settings; the password goes to docker by NAME, never on a command line
  PGPASSWORD="$(envval PGPASSWORD)"; export PGPASSWORD
  PGUSER="$(envval PGUSER)"; export PGUSER="${PGUSER:-kloudkart}"
  PGDATABASE="$(envval PGDATABASE)"; export PGDATABASE="${PGDATABASE:-kloudkart}"
  [ -n "$PGPASSWORD" ] || { echo "PGPASSWORD missing from .env"; exit 1; }
}
