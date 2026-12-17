# Usage: source scripts/shell_env.sh   (works from any folder)
set -a; source "$(dirname "${BASH_SOURCE[0]}")/../.env"; set +a
export PGHOST=localhost PGUSER="$POSTGRES_USER" PGDATABASE=streamstore PGPASSWORD="$POSTGRES_PASSWORD"
