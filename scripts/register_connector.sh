#!/bin/bash

set -euo pipefail

PROJECT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"

cd "$PROJECT_DIR"

python3 - "$@" <<'PY'
import json
import subprocess
import sys
import urllib.request
import urllib.parse
import urllib.error
from pathlib import Path


CONNECT_URL = "http://127.0.0.1:8083"

data = json.loads(
    Path("debezium/connector.json").read_text()
)

name = data["name"]
config = data["config"]
config["name"] = name


def get_postgres_env(variable):
    value = subprocess.check_output(
        [
            "docker", "compose", "exec", "-T",
            "postgres", "printenv", variable
        ],
        text=True
    ).rstrip("\n")

    if not value:
        raise SystemExit(
            f"Environment variable {variable} is empty"
        )

    return value


config["database.user"] = get_postgres_env("POSTGRES_USER")
config["database.password"] = get_postgres_env("POSTGRES_PASSWORD")
config["database.dbname"] = get_postgres_env("POSTGRES_DB")

if "--validate" in sys.argv:
    connector_class = urllib.parse.quote(
        config["connector.class"], safe=""
    )

    url = (
        f"{CONNECT_URL}/connector-plugins/"
        f"{connector_class}/config/validate"
    )
else:
    url = (
        f"{CONNECT_URL}/connectors/"
        f"{urllib.parse.quote(name, safe='')}/config"
    )

request = urllib.request.Request(
    url,
    data=json.dumps(config).encode("utf-8"),
    headers={"Content-Type": "application/json"},
    method="PUT"
)

try:
    with urllib.request.urlopen(request, timeout=60) as response:
        result = json.load(response)

        print(f"Connector: {name}")
        print(f"HTTP status: {response.status}")

        if "--validate" in sys.argv:
            errors = result.get("error_count", -1)
            print(f"Validation errors: {errors}")

            if errors != 0:
                for item in result.get("configs", []):
                    value = item.get("value", {})

                    if value.get("errors"):
                        print(
                            "Invalid parameter:",
                            value.get("name")
                        )

                raise SystemExit(1)

            print("Connector validation successful")
        else:
            print("Connector configuration applied successfully")

except urllib.error.HTTPError as error:
    raise SystemExit(
        f"Kafka Connect request failed: HTTP {error.code}"
    )

except urllib.error.URLError as error:
    raise SystemExit(
        f"Kafka Connect is unavailable: {error.reason}"
    )
PY
