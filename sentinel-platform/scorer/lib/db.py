"""Connections and value formatting for the local Sentinel databases."""

from datetime import datetime, timezone
import os
from pathlib import Path

import oracledb
import psycopg

from lib.checks import ROOT


def settings():
    values = {}
    path = ROOT / "docker" / ".env"
    if path.exists():
        for line in path.read_text(encoding="utf-8").splitlines():
            line = line.strip()
            if line and not line.startswith("#"):
                key, value = line.split("=", 1)
                values[key] = value.strip().strip("\"'")
    values.update(os.environ)
    return values


def connect(db, schema, config):
    if schema not in ("sentinel", "sentinel_dual"):
        raise ValueError("schema must be sentinel or sentinel_dual")
    prefix = "DB_APP" if schema == "sentinel" else "DB_DUAL"
    user, password = config[f"{prefix}_USER"], config[f"{prefix}_PASSWORD"]
    if user.lower() != schema:
        raise ValueError(f"{prefix}_USER must match the requested schema")
    if db == "oracle":
        return oracledb.connect(user=user, password=password,
                                dsn=f'127.0.0.1:{config["DB_PORT"]}/FREEPDB1')
    if db == "postgres":
        return psycopg.connect(host="127.0.0.1", port=int(config["POSTGRES_HOST_PORT"]),
                               dbname="sentinel", user=user, password=password)
    raise ValueError(f"Unknown database: {db}")


def format_value(value, field):
    if value is None:
        return ""
    if field in ("lastModified", "createdTs"):
        if not isinstance(value, datetime) or value.utcoffset() is None:
            raise ValueError(f"{field} must be a timezone-aware database timestamp")
        return value.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")
    if field == "closed":
        if isinstance(value, bool):
            return str(value)
        if str(value).lower() in ("true", "1"):
            return "True"
        if str(value).lower() in ("false", "0"):
            return "False"
        raise ValueError(f"Invalid closed value: {value!r}")
    return str(value)


def fetch_view(cursor, view, fields, db=None):
    cursor.execute(f"SELECT * FROM {view} WHERE 1=0")
    names = [col[0].lower().replace("_", "") for col in cursor.description]
    required = [field.lower().replace("_", "") for field in fields]
    if len(set(names)) != len(names) or any(field not in names for field in required):
        raise ValueError(f"{view}: expected columns {', '.join(fields)}; got {names}")
    indexes = [names.index(field) for field in required]
    projections = []
    for index, field in zip(indexes, fields):
        column = '"' + cursor.description[index][0].replace('"', '""') + '"'
        if db == "oracle" and field in ("lastModified", "createdTs"):
            if cursor.description[index][1] not in (oracledb.DB_TYPE_TIMESTAMP_TZ,
                                                      oracledb.DB_TYPE_TIMESTAMP_LTZ):
                raise ValueError(f"{view}.{field} must have a timezone-aware Oracle timestamp type")
            column = f"""TO_CHAR(SYS_EXTRACT_UTC({column}), 'YYYY-MM-DD"T"HH24:MI:SS.FF9"Z"')"""
        projections.append(column)
    cursor.execute(f"SELECT {', '.join(projections)} FROM {view}")
    rows = []
    for row in cursor:
        values = []
        for value, field in zip(row, fields):
            if db == "oracle" and field in ("lastModified", "createdTs"):
                if value is None:
                    raise ValueError(f"{view}.{field} cannot be null")
                values.append(value)
            else:
                values.append(format_value(value, field))
        rows.append(values)
    return rows
