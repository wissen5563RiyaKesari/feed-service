"""Reset Sentinel's topics, database schema, Mailpit and archive in place."""

import argparse
import os
from pathlib import Path
import shutil
import subprocess
import sys
import time

import psutil
import requests
from psycopg import Error as PostgresError, connect, sql

ROOT = Path(__file__).resolve().parents[2]
TOPICS = ("sentinel.feed.sign", "sentinel.feed.alert", "sentinel.feed.breach",
          "sentinel.feed.retry", "sentinel.feed.dlq")
KAFKA = ["docker", "exec", "sentinel-kafka"]
TOPIC_CMD = [*KAFKA, "/opt/kafka/bin/kafka-topics.sh", "--bootstrap-server", "localhost:9092"]
GROUP_CMD = [*KAFKA, "/opt/kafka/bin/kafka-consumer-groups.sh", "--bootstrap-server", "localhost:9092"]


def command(args, *, input_text=None, timeout=60):
    result = subprocess.run(args, input=input_text, text=True, capture_output=True, timeout=timeout)
    if result.returncode:
        raise RuntimeError(f"Command failed ({args[0]}): {result.stderr.strip()} {result.stdout.strip()}")
    return result.stdout


def archive_path(value):
    if (ROOT / "out").is_symlink():
        raise ValueError("out/ must not be a symbolic link")
    root = (ROOT / "out").resolve()
    path = (ROOT / value).resolve()
    if path == root or not path.is_relative_to(root):
        raise ValueError(f"ARCHIVE_ROOT must be a subdirectory inside {root}")
    if path.exists() and not path.is_dir():
        raise ValueError(f"ARCHIVE_ROOT is not a directory: {path}")
    return path


def check_pidfiles(force):
    directory = ROOT / "out/run"
    if not directory.exists():
        return
    for path in directory.glob("*.pid"):
        text = path.read_text(encoding="utf-8").strip()
        if not text.isdecimal() or int(text) < 1:
            raise ValueError(f"Invalid PID file: {path}")
        if psutil.pid_exists(int(text)):
            if not force:
                raise RuntimeError(f"Running process {text} in {path}; stop services or use --force")
            print(f"WARNING: proceeding with live process {text} (--force)", file=sys.stderr)


def running(container):
    names = command(["docker", "ps", "--format", "{{.Names}}"]).splitlines()
    return container in names


def oracle_sql(user, password, query):
    return command(
        ["docker", "exec", "-i", "sentinel-oracle", "sqlplus", "-L", "-s",
         f"{user}/{password}@//localhost:1521/FREEPDB1"],
        input_text=query,
        timeout=120,
    )


def validate_oracle(users):
    query = """whenever sqlerror exit failure
set heading off feedback off pagesize 0
select count(*) from user_objects
 where object_type not in ('TABLE','VIEW','SEQUENCE','SYNONYM','TYPE','TYPE BODY','INDEX','LOB','TRIGGER')
 and object_name not like 'BIN$%';
exit
"""
    for user, password in users:
        result = oracle_sql(user, password, query).strip()
        if result != "0":
            raise RuntimeError(f"Oracle schema {user} has unsupported objects: {result}")


def reset_postgres(users):
    with connect(host="127.0.0.1", port=int(os.environ["POSTGRES_HOST_PORT"]),
                 dbname="sentinel", user="postgres", password=os.environ["ORACLE_ADMIN_PASSWORD"]) as conn:
        with conn.cursor() as cur:
            for user, _ in users:
                cur.execute(sql.SQL("DROP SCHEMA {} CASCADE").format(sql.Identifier(user)))
                cur.execute(sql.SQL("CREATE SCHEMA {} AUTHORIZATION {}").format(
                    sql.Identifier(user), sql.Identifier(user)))


def reset_topics(topics, partitions):
    existing = set(command([*TOPIC_CMD, "--list"]).split())
    for topic in topics:
        if topic in existing:
            command([*TOPIC_CMD, "--delete", "--topic", topic])
    deadline = time.monotonic() + 60
    while True:
        remaining = set(command([*TOPIC_CMD, "--list"]).split()) & set(topics)
        if not remaining:
            break
        if time.monotonic() >= deadline:
            raise RuntimeError(f"Topics still exist after deletion: {sorted(remaining)}")
        time.sleep(1)
    for topic in TOPICS:
        command([*TOPIC_CMD, "--create", "--if-not-exists", "--topic", topic,
                 "--partitions", str(partitions), "--replication-factor", "1"])


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--confirm", action="store_true", help="approve permanent deletion of Sentinel data")
    parser.add_argument("--dual", action="store_true")
    parser.add_argument("--force", action="store_true")
    parser.add_argument("--archive-root", help="override ARCHIVE_ROOT (must stay inside out/)")
    args = parser.parse_args(argv)
    if not args.confirm:
        parser.error("--confirm is required: this permanently deletes Sentinel data")
    try:
        archive = archive_path(args.archive_root if args.archive_root is not None else os.environ["ARCHIVE_ROOT"])
        check_pidfiles(args.force)
        oracle = running("sentinel-oracle")
        postgres = running("sentinel-postgres")
        if oracle == postgres:
            raise RuntimeError("Exactly one Sentinel database container must be running")
        users = [(os.environ["DB_APP_USER"], os.environ["DB_APP_PASSWORD"])]
        if args.dual:
            users.append((os.environ["DB_DUAL_USER"], os.environ["DB_DUAL_PASSWORD"]))
        partitions = int(os.environ["TOPIC_PARTITIONS"])
        if partitions <= 0:
            raise ValueError("TOPIC_PARTITIONS must be positive")
        if oracle:
            validate_oracle(users)
        mail_url = f'http://127.0.0.1:{int(os.environ["MAILPIT_UI_PORT"])}/api/v1/messages'
        requests.get(mail_url, timeout=10).raise_for_status()
        topics = list(TOPICS) + ([topic + ".dual" for topic in TOPICS] if args.dual else [])
        groups = command([*GROUP_CMD, "--list"]).split()
        if groups:
            command([*GROUP_CMD, "--delete", "--all-groups"])
            remaining_groups = command([*GROUP_CMD, "--list"]).split()
            if remaining_groups:
                raise RuntimeError(f"Consumer groups were not deleted: {remaining_groups}")
        reset_topics(topics, partitions)
        if oracle:
            purge = (ROOT / "docker/init/purge-schema.sql").read_text(encoding="utf-8")
            for user, password in users:
                oracle_sql(user, password, purge)
        else:
            reset_postgres(users)
        requests.delete(mail_url, timeout=30).raise_for_status()
        if archive.exists():
            for child in archive.iterdir():
                if child.is_dir() and not child.is_symlink():
                    shutil.rmtree(child)
                else:
                    child.unlink()
        hook = os.environ.get("POST_RESET_CMD", "")
        if hook:
            subprocess.run(hook, shell=True, cwd=ROOT, check=True)
        print("Sentinel fast reset complete.")
        return 0
    except (OSError, ValueError, RuntimeError, KeyError, subprocess.SubprocessError,
            requests.RequestException, psutil.Error, PostgresError) as exc:
        print(f"ERROR: reset failed; state may be partially reset: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
