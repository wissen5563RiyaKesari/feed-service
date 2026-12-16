"""Check planned host ports and report Docker port bindings without changing them."""

import json
import os
import socket
import subprocess
import sys

PORTS = {
    "KAFKA_HOST_PORT": 9092,
    "KAFKA_UI_PORT": 8085,
    "DB_PORT": 1521,
    "POSTGRES_HOST_PORT": 5433,
    "MAILPIT_UI_PORT": 8025,
    "MAILPIT_SMTP_PORT": 1025,
    "CONSOLE_PORT": 4200,
    "HOSPITAL_PORT": 8090,
    "FEED_PORT_BASE": 8091,
}


def configured_ports():
    ports = {}
    for name, default in PORTS.items():
        value = os.environ.get(name, str(default))
        try:
            port = int(value)
        except ValueError as exc:
            raise ValueError(f"{name} must be a port number, got {value!r}") from exc
        if not 1 <= port <= 65535:
            raise ValueError(f"{name} must be between 1 and 65535, got {port}")
        if port in ports:
            raise ValueError(f"{name} and {ports[port]} both use port {port}")
        ports[port] = name
    second_feed_port = next(port for port, name in ports.items() if name == "FEED_PORT_BASE") + 1
    if second_feed_port > 65535:
        raise ValueError("FEED_PORT_BASE must leave room for a second instance")
    if second_feed_port in ports:
        raise ValueError(f"Second feed port conflicts with {ports[second_feed_port]} at {second_feed_port}")
    ports[second_feed_port] = "FEED_PORT_BASE + 1"
    return ports


def listening(port):
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.settimeout(0.5)
        return sock.connect_ex(("127.0.0.1", port)) == 0


def docker_containers():
    ids = subprocess.run(
        ["docker", "ps", "-aq"], check=True, capture_output=True, text=True
    ).stdout.split()
    if not ids:
        return []
    result = subprocess.run(
        ["docker", "inspect", *ids], check=True, capture_output=True, text=True
    )
    return json.loads(result.stdout)


def inspect_bindings(containers, ports):
    sentinel_running = set()
    warnings = []
    for container in containers:
        name = container["Name"].lstrip("/")
        running = container["State"]["Running"]
        labels = container["Config"].get("Labels") or {}
        sentinel = labels.get("com.docker.compose.project") == "sentinel" and name.startswith("sentinel-")
        for bindings in (container["HostConfig"].get("PortBindings") or {}).values():
            for binding in bindings or []:
                host_port = binding.get("HostPort", "")
                if host_port.isdigit() and int(host_port) in ports:
                    port = int(host_port)
                    if sentinel and running and binding.get("HostIp", "") in ("", "0.0.0.0", "127.0.0.1"):
                        sentinel_running.add(port)
                    elif not sentinel:
                        state = "running" if running else "stopped"
                        warnings.append(f"{name} ({state}) publishes port {port}")
    return sentinel_running, warnings


def main(args):
    if args:
        if len(args) != 1:
            print("Usage: portcheck.py [PORT]", file=sys.stderr)
            return 2
        try:
            port = int(args[0])
            if not 1 <= port <= 65535:
                raise ValueError("port must be between 1 and 65535")
        except ValueError as exc:
            print(f"ERROR: invalid port: {exc}", file=sys.stderr)
            return 2
        return 0 if listening(port) else 1
    try:
        ports = configured_ports()
        sentinel_running, warnings = inspect_bindings(docker_containers(), ports)
        for warning in warnings:
            print(f"WARNING: {warning}", file=sys.stderr)
        conflicts = [port for port in ports if listening(port) and port not in sentinel_running]
        for port in conflicts:
            print(f"ERROR: port {port} ({ports[port]}) is already in use", file=sys.stderr)
        return 1 if conflicts else 0
    except (ValueError, KeyError, json.JSONDecodeError, OSError, subprocess.CalledProcessError) as exc:
        print(f"ERROR: cannot check ports: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
