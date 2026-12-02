#!/usr/bin/env bash
# Löscht den kompletten State des Dev-Clusters (.dev-cluster/).
# Vorher laufenden Cluster mit Strg-C beenden!
set -euo pipefail
cd "$(git rev-parse --show-toplevel)"

if [[ -d .dev-cluster ]]; then
  rm -rf .dev-cluster
  echo "Dev-Cluster-State gelöscht."
else
  echo "Kein State gefunden (.dev-cluster/)."
fi
