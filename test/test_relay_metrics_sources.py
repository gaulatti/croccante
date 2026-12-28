#!/usr/bin/env python3
"""Process-source and parsing boundaries of the relay metrics collector."""

from __future__ import annotations

import email.message
import importlib.util
import os
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

os.environ.setdefault("PROGRAM_ID", "bounded-test-program")
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import relay_metrics

STAT_PATH = Path("/proc/1/stat")
STATUS_PATH = Path("/proc/1/status")
FD_PATH = Path("/proc/1/fd")


def fake_proc(stat: str, status: str):
    def read(path: Path, default: str = "") -> str:
        if path == STAT_PATH:
            return stat
        if path == STATUS_PATH:
            return status
        return default

    return read


def stat_line(user: str = "300", system: str = "200") -> str:
    fields = ["1", "(init)", "S"] + ["0"] * 10 + [user, system] + ["0"] * 10
    return " ".join(fields)


def process_samples(stat: str, status: str, ticks: int = 100, descriptors: object = 4) -> dict[str, float]:
    def iterdir(path: Path):
        if path != FD_PATH:
            raise AssertionError(path)
        if isinstance(descriptors, Exception):
            raise descriptors
        return iter([Path(str(index)) for index in range(descriptors)])  # type: ignore[call-overload]

    lines: list[str] = []
    with (
        patch.object(relay_metrics, "_read_text", fake_proc(stat, status)),
        patch.object(relay_metrics.os, "sysconf", return_value=ticks),
        patch.object(Path, "iterdir", iterdir),
    ):
        relay_metrics._process_metrics(lines)
    return {
        line.rsplit(" ", 1)[0]: float(line.rsplit(" ", 1)[1])
        for line in lines
        if not line.startswith("#")
    }


class ProcessMetricsTest(unittest.TestCase):
    def test_reads_cpu_memory_and_descriptors_from_pid_one(self) -> None:
        samples = process_samples(stat_line(), "Name:\tinit\nVmRSS:\t   2048 kB\n", descriptors=4)
        self.assertEqual(samples["croccante_process_cpu_seconds_total"], 5.0)
        self.assertEqual(samples["croccante_process_resident_memory_bytes"], 2048 * 1024)
        self.assertEqual(samples["croccante_process_open_fds"], 4)

    def test_unparseable_cpu_counters_report_zero(self) -> None:
        samples = process_samples(stat_line(user="x"), "VmRSS:\t10 kB\n")
        self.assertEqual(samples["croccante_process_cpu_seconds_total"], 0.0)

    def test_short_stat_or_missing_clock_ticks_report_zero_cpu(self) -> None:
        self.assertEqual(process_samples("1 (init) S", "")["croccante_process_cpu_seconds_total"], 0.0)
        self.assertEqual(process_samples(stat_line(), "", ticks=0)["croccante_process_cpu_seconds_total"], 0.0)

    def test_malformed_or_absent_resident_memory_reports_zero(self) -> None:
        for status in ("VmRSS:\n", "VmRSS:\tmany kB\n", "Name:\tinit\n", ""):
            with self.subTest(status=status):
                samples = process_samples(stat_line(), status)
                self.assertEqual(samples["croccante_process_resident_memory_bytes"], 0)

    def test_unreadable_descriptor_table_reports_zero(self) -> None:
        samples = process_samples(stat_line(), "", descriptors=PermissionError("denied"))
        self.assertEqual(samples["croccante_process_open_fds"], 0)


class ParsingBoundaryTest(unittest.TestCase):
    def test_non_integer_counters_fall_back_to_their_default(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "counter"
            path.write_text("not-a-number\n", encoding="utf-8")
            self.assertEqual(relay_metrics._read_nonnegative_int(path, 7), 7)
            path.write_text("-5\n", encoding="utf-8")
            self.assertEqual(relay_metrics._read_nonnegative_int(path, 7), 0)
            self.assertEqual(relay_metrics._read_nonnegative_int(Path(directory) / "missing", 9), 9)

    def test_non_finite_samples_are_exposed_as_zero(self) -> None:
        self.assertEqual(relay_metrics._sample("croccante_example", float("nan")), "croccante_example 0")
        self.assertEqual(relay_metrics._sample("croccante_example", float("inf"), slot="1"), 'croccante_example{slot="1"} 0')

    def test_label_values_are_escaped(self) -> None:
        self.assertEqual(relay_metrics._escape_label('a"b\\c\nd'), 'a\\"b\\\\c\\nd')
        self.assertEqual(relay_metrics._labels({}), "")

    def test_unsafe_build_versions_are_not_exposed(self) -> None:
        with tempfile.TemporaryDirectory() as directory, patch.object(relay_metrics, "STATE_DIR", Path(directory)):
            with patch.object(relay_metrics, "BUILD_VERSION", "bad version with spaces"):
                payload = relay_metrics.collect()
        self.assertIn('version="unknown"', payload)
        self.assertNotIn("bad version", payload)

    def test_bus_source_is_one_bounded_sample_and_switches_are_counted(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            program = Path(directory)
            (program / "control").mkdir()
            (program / "control" / "requested.state").write_text("started\n", encoding="utf-8")
            (program / "bus.mode").write_text("filler\n", encoding="utf-8")
            (program / "bus.switches.total").write_text("3\n", encoding="utf-8")
            with patch.object(relay_metrics, "_process_metrics", lambda lines: None):
                payload = relay_metrics.collect([("fifthbell", program)])
        sources = [line for line in payload.splitlines() if line.startswith("croccante_bus_source{")]
        self.assertEqual(sources, ['croccante_bus_source{program="fifthbell",source="filler"} 1'])
        self.assertIn('croccante_bus_switches_total{program="fifthbell"} 3', payload)

    def test_stopped_program_has_no_current_bus_source_but_keeps_its_switch_count(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            program = Path(directory)
            (program / "control").mkdir()
            (program / "control" / "requested.state").write_text("stopped\n", encoding="utf-8")
            (program / "bus.mode").write_text("relaying\n", encoding="utf-8")
            (program / "bus.switches.total").write_text("2\n", encoding="utf-8")
            with patch.object(relay_metrics, "_process_metrics", lambda lines: None):
                payload = relay_metrics.collect([("fifthbell", program)])
        self.assertFalse([line for line in payload.splitlines() if line.startswith("croccante_bus_source{")])
        self.assertIn('croccante_bus_switches_total{program="fifthbell"} 2', payload)


class MetricsListenerContractTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        path = Path(__file__).resolve().parents[1] / "control-server.py"
        spec = importlib.util.spec_from_file_location("control_server_metrics_test", path)
        cls.server = importlib.util.module_from_spec(spec)
        assert spec.loader is not None
        spec.loader.exec_module(cls.server)

    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        root = Path(directory.name)
        control_token, metrics_token = root / "control", root / "metrics"
        control_token.write_text("control-secret\n", encoding="utf-8")
        metrics_token.write_text("metrics-secret\n", encoding="utf-8")
        for name, path in (("TOKEN_FILE", control_token), ("METRICS_TOKEN_FILE", metrics_token)):
            patcher = patch.object(self.server, name, path)
            patcher.start()
            self.addCleanup(patcher.stop)

    def handler(self, listener_type, method: str, path: str, token: str | None):
        handler = listener_type.__new__(listener_type)
        handler.path = path
        handler.command = method
        handler.headers = email.message.Message()
        if token is not None:
            handler.headers["Authorization"] = f"Bearer {token}"
        outcomes = []
        handler.send_json = lambda status, payload: outcomes.append((status, payload))
        handler.send_empty = lambda status: outcomes.append((status, None))
        handler.send_metrics = lambda: outcomes.append((200, "metrics"))
        return handler, outcomes

    def test_metrics_and_control_tokens_are_not_interchangeable(self):
        self.assertTrue(self.handler(self.server.Handler, "GET", "/", "control-secret")[0].authenticated())
        self.assertFalse(self.handler(self.server.Handler, "GET", "/", "metrics-secret")[0].authenticated())
        self.assertTrue(self.handler(self.server.MetricsHandler, "GET", "/", "metrics-secret")[0].authenticated())
        self.assertFalse(self.handler(self.server.MetricsHandler, "GET", "/", "control-secret")[0].authenticated())

    def test_metrics_listener_needs_the_bearer_then_serves_only_get_metrics(self):
        listener = self.server.MetricsHandler
        missing, denied = self.handler(listener, "GET", "/metrics", None)
        missing.do_GET()
        wrong, refused = self.handler(listener, "GET", "/metrics", "control-secret")
        wrong.do_GET()
        self.assertEqual([status for status, _ in denied], [401])
        self.assertEqual([status for status, _ in refused], [401])
        valid, served = self.handler(listener, "GET", "/metrics", "metrics-secret")
        valid.do_GET()
        self.assertEqual(served, [(200, "metrics")])
        other, not_found = self.handler(listener, "GET", "/v1/programs", "metrics-secret")
        other.do_GET()
        self.assertEqual(not_found, [(404, None)])

    def test_metrics_listener_binds_its_own_port_on_a_thread_and_a_bind_failure_is_raised(self):
        with patch.object(self.server, "ThreadingHTTPServer") as server_class, patch.object(self.server.threading, "Thread") as thread_class:
            self.server.serve_metrics()
        server_class.assert_called_once_with((self.server.METRICS_BIND, self.server.METRICS_PORT), self.server.MetricsHandler)
        thread_class.assert_called_once()
        self.assertIs(thread_class.call_args.kwargs["target"], server_class.return_value.serve_forever)
        self.assertTrue(thread_class.call_args.kwargs["daemon"])
        thread_class.return_value.start.assert_called_once_with()
        with patch.object(self.server, "ThreadingHTTPServer", side_effect=OSError("address already in use")), patch.object(self.server.threading, "Thread") as thread_class:
            with self.assertRaises(OSError):
                self.server.serve_metrics()
            thread_class.assert_not_called()

    def test_metrics_listener_refuses_every_write_verb(self):
        listener = self.server.MetricsHandler
        unauthenticated, denied = self.handler(listener, "POST", "/v1/programs", None)
        unauthenticated.do_POST()
        authenticated, wrong_method = self.handler(listener, "POST", "/metrics", "metrics-secret")
        authenticated.do_POST()
        put, put_refused = self.handler(listener, "PUT", "/metrics", "metrics-secret")
        put.do_PUT()
        self.assertEqual(denied, [(401, {"error": "unauthorized"})])
        self.assertEqual(wrong_method, [(404, None)])
        self.assertEqual(put_refused, [(404, None)])


if __name__ == "__main__":
    unittest.main()
