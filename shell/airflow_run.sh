#!/usr/bin/env bash
set -euo pipefail

if [[ -z "${VIRTUAL_ENV:-}" ]]; then
  echo "Activate .venv-airflow34 before starting Airflow." >&2
  exit 1
fi

if [[ "$(python -c 'from importlib.metadata import version; print(version("apache-airflow"))')" != "3.4.0" ]]; then
  echo "This script requires Apache Airflow 3.4.0." >&2
  exit 1
fi

export AIRFLOW_HOME="${AIRFLOW_HOME:-$HOME/airflow}"
exec airflow standalone
