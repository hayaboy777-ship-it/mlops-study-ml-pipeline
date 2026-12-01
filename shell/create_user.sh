#!/usr/bin/env bash
set -euo pipefail

AIRFLOW_HOME="${AIRFLOW_HOME:-$HOME/airflow}"
PASSWORD_FILE="${AIRFLOW_HOME}/simple_auth_manager_passwords.json.generated"

if [[ ! -f "$PASSWORD_FILE" ]]; then
  echo "Start airflow standalone first; it creates the admin account and password file." >&2
  exit 1
fi

echo "Airflow standalone uses its generated admin account. Password file: ${PASSWORD_FILE}"
