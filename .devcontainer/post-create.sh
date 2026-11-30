#!/usr/bin/env bash
# Runs once when the dev container / codespace is created.
set -euo pipefail

# Python environment with all local-development dependencies
pip install --quiet --user uv
uv venv .venv --python 3.12
uv pip install --quiet --python .venv/bin/python -r requirements.txt

# dbt packages
(cd dbt && ../.venv/bin/dbt deps --profiles-dir . >/dev/null)

# Kaggle CLI: use the KAGGLE_API_TOKEN Codespaces secret if it is set
if [ -n "${KAGGLE_API_TOKEN:-}" ]; then
  mkdir -p ~/.kaggle
  printf '%s' "$KAGGLE_API_TOKEN" > ~/.kaggle/access_token
  chmod 600 ~/.kaggle/access_token
fi

echo
echo "Environment ready:"
echo "  java  : $(java -version 2>&1 | head -1)"
echo "  python: $(.venv/bin/python --version)"
echo "  dbt   : $(.venv/bin/dbt --version 2>/dev/null | sed -n 's/.*installed: //p' | head -1)"
echo "  docker: $(docker --version 2>/dev/null || echo 'starting...')"
