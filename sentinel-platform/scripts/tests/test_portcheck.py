import importlib.util
import os
from pathlib import Path
import socket
import unittest
from unittest.mock import patch


path = Path(__file__).resolve().parents[1] / "lib" / "portcheck.py"
spec = importlib.util.spec_from_file_location("portcheck", path)
portcheck = importlib.util.module_from_spec(spec)
spec.loader.exec_module(portcheck)


def container(name, running, project, port, host_ip=""):
    return {
        "Name": "/" + name,
        "State": {"Running": running},
        "Config": {"Labels": {"com.docker.compose.project": project}},
        "HostConfig": {
            "PortBindings": {"80/tcp": [{"HostPort": str(port), "HostIp": host_ip}]}
        },
    }


class PortCheckTests(unittest.TestCase):
    def test_defaults_and_overrides(self):
        with patch.dict(os.environ, {"KAFKA_HOST_PORT": "19092"}, clear=True):
            ports = portcheck.configured_ports()
        self.assertEqual(ports[19092], "KAFKA_HOST_PORT")
        self.assertEqual(ports[8025], "MAILPIT_UI_PORT")

    def test_second_feed_port_tracks_base(self):
        with patch.dict(os.environ, {"FEED_PORT_BASE": "18091"}, clear=True):
            ports = portcheck.configured_ports()
        self.assertEqual(ports[18092], "FEED_PORT_BASE + 1")
        for value in ("65535", "8024"):
            with self.subTest(value=value), patch.dict(
                os.environ, {"FEED_PORT_BASE": value}, clear=True
            ):
                with self.assertRaises(ValueError):
                    portcheck.configured_ports()

    def test_invalid_and_duplicate_ports_are_rejected(self):
        for value in ("invalid", "0", "65536", "8025"):
            with self.subTest(value=value), patch.dict(
                os.environ, {"KAFKA_HOST_PORT": value}, clear=True
            ):
                with self.assertRaises(ValueError):
                    portcheck.configured_ports()

    def test_live_and_closed_loopback_port(self):
        with socket.socket() as sock:
            sock.bind(("127.0.0.1", 0))
            sock.listen()
            port = sock.getsockname()[1]
            self.assertTrue(portcheck.listening(port))
        self.assertFalse(portcheck.listening(port))

    def test_only_running_sentinel_compose_binding_is_allowed(self):
        containers = [
            container("sentinel-kafka-1", True, "sentinel", 9092),
            container("sentinel-ui-1", False, "sentinel", 8085),
            container("sentinel-impostor", True, "other", 8025),
            container("other", False, "other", 8085),
            container("sentinel-remote-1", True, "sentinel", 8090, "192.0.2.1"),
        ]
        allowed, warnings = portcheck.inspect_bindings(containers, {9092, 8085, 8025, 8090})
        self.assertEqual(allowed, {9092})
        self.assertEqual(len(warnings), 2)
        self.assertTrue(any("stopped" in warning and "8085" in warning for warning in warnings))

    def test_main_fails_for_unknown_listener_and_allows_sentinel(self):
        with patch.object(portcheck, "docker_containers", return_value=[]), patch.object(
            portcheck, "listening", side_effect=lambda port: port == 9092
        ), patch.dict(os.environ, {}, clear=True):
            self.assertEqual(portcheck.main([]), 1)
        with patch.object(
            portcheck, "docker_containers",
            return_value=[container("sentinel-kafka-1", True, "sentinel", 9092)]
        ), patch.object(
            portcheck, "listening", side_effect=lambda port: port == 9092
        ), patch.dict(os.environ, {}, clear=True):
            self.assertEqual(portcheck.main([]), 0)

    def test_docker_failure_is_not_silenced(self):
        with patch.object(portcheck, "docker_containers", side_effect=OSError("test failure")):
            self.assertEqual(portcheck.main([]), 1)

    def test_single_port_cli_and_invalid_arguments(self):
        with patch.object(portcheck, "listening", side_effect=lambda port: port == 9092):
            self.assertEqual(portcheck.main(["9092"]), 0)
            self.assertEqual(portcheck.main(["9093"]), 1)
            self.assertEqual(portcheck.main(["bad"]), 2)
            self.assertEqual(portcheck.main(["0"]), 2)
            self.assertEqual(portcheck.main(["1", "2"]), 2)


if __name__ == "__main__":
    unittest.main()
