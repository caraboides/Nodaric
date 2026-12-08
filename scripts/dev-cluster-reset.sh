#!/usr/bin/env bash
# Deletes the complete state of the dev cluster (.dev-cluster/).
# Stop a running cluster with Ctrl-C first!
set -euo pipefail
cd "$(git rev-parse --show-toplevel)"

if [[ -d .dev-cluster ]]; then
  rm -rf .dev-cluster
  echo "Dev cluster state deleted."
else
  echo "No state found (.dev-cluster/)."
fi
