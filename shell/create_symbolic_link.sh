#!/usr/bin/env bash
set -euo pipefail

PROJECT_ROOT="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)"
AIRFLOW_HOME="${AIRFLOW_HOME:-$HOME/airflow}"
DAGS_DIR="${AIRFLOW_HOME}/dags"

mkdir -p "$DAGS_DIR"
ln -sfn "${PROJECT_ROOT}/features" "${DAGS_DIR}/features"
ln -sfn "${PROJECT_ROOT}/models" "${DAGS_DIR}/models"
ln -sfn "${PROJECT_ROOT}/support" "${DAGS_DIR}/support"
ls -al "$DAGS_DIR"
