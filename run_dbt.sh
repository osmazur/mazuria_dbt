#!/usr/bin/env bash
#
# Canonical dbt-core build for the Mazuria project. Used by Airflow (the
# mazuria_etl DAG SSHes to the Airflow VM and runs this) and runnable by hand.
#
# - Relocatable (works from whatever directory it lives in).
# - Bootstraps the venv + dbt on first run via setup_local_dbt.sh.
# - Loads DB creds from .env and uses the committed profile (profile/).
# - Builds with --target prod by default (-> dbt_prod_* schemas); override with
#   DBT_TARGET=dev for a sandbox build into dbt_dev_oleksandr.

set -euo pipefail
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$HERE"

# On the VM the checkout always tracks main; pull latest. On a feature branch
# (local dev) skip the pull so we don't merge main into the branch.
branch="$(git rev-parse --abbrev-ref HEAD 2>/dev/null || echo unknown)"
if [ "$branch" = "main" ]; then
    git pull --ff-only origin main
fi

# Bootstrap the environment on first run (creates env/, installs dbt, deps).
# if [ ! -x "env/bin/dbt" ]; then
#     echo "venv missing — bootstrapping via setup_local_dbt.sh..."
    ./setup_local_dbt.sh
# fi

source env/bin/activate

# Load DB credentials and point dbt at the committed profile.
set -a
source "$HERE/.env" 2>/dev/null || true
set +a
export DBT_PROFILES_DIR="$HERE/profile"

# Package downloads occasionally return a non-tarball ("not a gzip file") from
# hub.getdbt.com / GitHub. Retry with backoff; if every attempt fails but the
# pinned packages are already installed, carry on with them.
deps_ok=0
for attempt in 1 2 3 4 5; do
    if dbt deps; then deps_ok=1; break; fi
    echo "dbt deps failed (attempt $attempt/5); retrying in $((attempt * 20))s"
    sleep $((attempt * 20))
done
if [ "$deps_ok" -ne 1 ]; then
    if [ -d dbt_packages/dbt_utils ] && [ -d dbt_packages/dbt_date ]; then
        echo "WARNING: dbt deps kept failing; using packages already in dbt_packages/"
    else
        echo "ERROR: dbt deps failed and no installed packages to fall back on" >&2
        exit 1
    fi
fi

dbt build --target "${DBT_TARGET:-prod}"
