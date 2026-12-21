#!/usr/bin/env python3
"""Blue/green swap orchestration (deploy/bluegreen.sh) with a mocked docker CLI.

The script is driven against a fake `docker` executable that keeps container
state in a JSON file and appends every invocation to a call log. No Docker
daemon, registry, network or real control API is touched. The in-container
control helper is exercised separately with urllib mocked.
"""

from __future__ import annotations

import importlib.util
import json
import os
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import MagicMock, patch

ROOT = Path(__file__).resolve().parents[1]
SCRIPT = ROOT / "deploy" / "bluegreen.sh"
CONTROL_CALL = ROOT / "deploy" / "control_call.py"

FAKE_DOCKER = r'''#!{python}
import json, os, sys
state_path = os.environ["FAKE_STATE"]
log_path = os.environ["FAKE_LOG"]
with open(state_path) as handle:
    state = json.load(handle)
args = sys.argv[1:]
with open(log_path, "a") as handle:
    handle.write(json.dumps(args) + "\n")

def save():
    with open(state_path, "w") as handle:
        json.dump(state, handle)

def failing(action, name):
    return f"{action}:{name}" in os.environ.get("FAKE_FAIL", "").split(",")

def name_after(flag):
    return args[args.index(flag) + 1]

cmd = args[0]
if cmd == "network":
    sys.exit(0)
if cmd == "image":
    sys.exit(1)  # not present locally, so the script pulls
if cmd == "pull":
    sys.exit(0)
if cmd == "logs":
    sys.exit(0)
if cmd == "inspect":
    fmt = None
    if "-f" in args:
        fmt = args[args.index("-f") + 1]
    name = args[-1]
    if name not in state:
        sys.exit(1)
    box = state[name]
    if fmt == "{{.State.Running}}":
        print("true" if box["running"] else "false")
    elif fmt == "{{.State.Health.Status}}":
        print(box["health"] if box["running"] else "none")
    sys.exit(0)
if cmd == "run":
    name = name_after("--name")
    if failing("run", name):
        sys.exit(1)
    state[name] = {"running": True, "health": "healthy", "image": args[-1]}
    save()
    sys.exit(0)
if cmd == "start":
    name = args[1]
    if name not in state:
        sys.exit(1)
    state[name]["running"] = True
    state[name]["health"] = "healthy"
    save()
    sys.exit(0)
if cmd == "stop":
    state[args[1]]["running"] = False
    save()
    sys.exit(0)
if cmd == "rm":
    state.pop(args[-1], None)
    save()
    sys.exit(0)
if cmd == "exec":
    rest = [a for a in args[1:] if a != "-i"]
    name, command = rest[0], rest[1:]
    if command[0] == "nginx":
        if "-t" in command:
            sys.exit(int(os.environ.get("FAKE_NGINX_T", "0")))
        sys.exit(0)
    if command[0] == "python3":
        action = command[3]
        if failing(action, name):
            print("control call failed: HTTP 500 Internal Server Error", file=sys.stderr)
            sys.exit(1)
        sys.exit(0)
    sys.exit(1)
print("fake docker: unexpected " + repr(args), file=sys.stderr)
sys.exit(2)
'''


class BlueGreenTest(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = Path(tempfile.mkdtemp(prefix="bluegreen-test-"))
        self.root = self.tmp / "croccante"
        self.root.mkdir()
        (self.root / "control-token").write_text("token\n")
        (self.root / "aws-credentials").write_text("[default]\n")
        (self.root / "fillers").mkdir()
        self.selection = self.tmp / "selection.json"
        self.selection.write_text(json.dumps({"version": "dest-1", "destinations": []}))
        self.fake = self.tmp / "docker"
        self.fake.write_text(FAKE_DOCKER.replace("{python}", sys.executable))
        self.fake.chmod(0o755)
        self.state_path = self.tmp / "state.json"
        self.log_path = self.tmp / "calls.log"
        self.log_path.write_text("")

    def tearDown(self) -> None:
        for path in sorted(self.tmp.rglob("*"), reverse=True):
            if path.is_file():
                path.unlink()
            elif path.is_dir():
                path.rmdir()
        self.tmp.rmdir()

    def set_state(self, containers: dict[str, dict], active: str | None = None, front_to: str | None = None) -> None:
        if front_to is not None:
            containers = {**containers, "croccante-front": {"running": True, "health": "none"}}
        self.state_path.write_text(json.dumps(containers))
        bluegreen = self.root / "bluegreen"
        bluegreen.mkdir(exist_ok=True)
        if active is not None:
            (bluegreen / "active").write_text(active + "\n")
        if front_to is not None:
            front = bluegreen / "front"
            front.mkdir(exist_ok=True)
            (front / "active-upstream.conf").write_text(
                f"upstream active {{\n    server croccante-{front_to}:1935;\n}}\n"
            )

    def run_script(self, *args: str, fail: str = "", nginx_t: int = 0, extra: dict | None = None,
                   env_drop: tuple[str, ...] = ()) -> subprocess.CompletedProcess:
        env = {
            "PATH": os.environ.get("PATH", ""),
            "BG_DOCKER": str(self.fake),
            "BG_ROOT": str(self.root),
            "BG_CONTROL_CALL": str(CONTROL_CALL),
            "BG_FRONT_IMAGE": "croccante-front:test",
            "BG_STREAM_ID": "program-under-test",
            "AWS_REGION": "eu-west-1",
            "BG_IMAGE": "ghcr.io/example/croccante:new",
            "BG_FILLER_VERSION": "dest-1",
            "BG_SELECTION_FILE": str(self.selection),
            "FAKE_STATE": str(self.state_path),
            "FAKE_LOG": str(self.log_path),
            "FAKE_FAIL": fail,
            "FAKE_NGINX_T": str(nginx_t),
            "SLEEP": "0",
        }
        for key in env_drop:
            env.pop(key, None)
        env.update(extra or {})
        return subprocess.run(
            ["sh", str(SCRIPT), *args], env=env, capture_output=True, text=True, timeout=60
        )

    def calls(self) -> list[list[str]]:
        return [json.loads(line) for line in self.log_path.read_text().splitlines() if line]

    def call_index(self, predicate) -> int:
        for index, call in enumerate(self.calls()):
            if predicate(call):
                return index
        raise AssertionError("expected call not found in " + repr(self.calls()))

    def containers(self) -> dict:
        return json.loads(self.state_path.read_text())

    def active(self) -> str:
        return (self.root / "bluegreen" / "active").read_text().strip()

    def front_config(self) -> str:
        return (self.root / "bluegreen" / "front" / "active-upstream.conf").read_text()

    def test_first_deploy_brings_blue_on_air(self) -> None:
        self.set_state({}, active=None)
        result = self.run_script("deploy")
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        containers = self.containers()
        self.assertTrue(containers["croccante-blue"]["running"])
        self.assertNotIn("croccante-green", containers)
        self.assertEqual(self.active(), "blue")
        self.assertIn("server croccante-blue:1935;", self.front_config())
        self.assertFalse(any(call[:2] == ["stop", "croccante-blue"] for call in self.calls()))

    def test_deploy_releases_old_colour_before_opening_new_and_stops_it(self) -> None:
        self.set_state(
            {"croccante-blue": {"running": True, "health": "healthy"}},
            active="blue",
            front_to="blue",
        )
        result = self.run_script("deploy")
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        release = self.call_index(lambda c: c[0] == "exec" and "croccante-blue" in c and "stop" in c)
        open_green = self.call_index(lambda c: c[0] == "exec" and "croccante-green" in c and "start" in c)
        stop_blue = self.call_index(lambda c: c[:2] == ["stop", "croccante-blue"])
        self.assertLess(release, open_green, "blue must release destination keys before green opens them")
        self.assertLess(open_green, stop_blue)
        containers = self.containers()
        self.assertTrue(containers["croccante-green"]["running"])
        self.assertFalse(containers["croccante-blue"]["running"])
        self.assertEqual(self.active(), "green")
        self.assertIn("server croccante-green:1935;", self.front_config())

    def test_import_failure_at_step_3_keeps_blue_relaying_and_removes_green(self) -> None:
        self.set_state(
            {"croccante-blue": {"running": True, "health": "healthy"}},
            active="blue",
            front_to="blue",
        )
        result = self.run_script("deploy", fail="import:croccante-green")
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("step 3", result.stderr)
        self.assertIn("blue keeps relaying", result.stderr)
        containers = self.containers()
        self.assertNotIn("croccante-green", containers, "green must be removed after a failed import")
        self.assertTrue(containers["croccante-blue"]["running"], "blue must keep relaying")
        self.assertEqual(self.active(), "blue")
        self.assertIn("server croccante-blue:1935;", self.front_config())
        commands = [c for c in self.calls() if c and c[0] == "exec"]
        self.assertFalse(any("stop" in c for c in commands), "no destination key may be released")
        self.assertFalse(any(c[:2] == ["stop", "croccante-blue"] for c in self.calls()))
        self.assertFalse(any("reload" in c for c in commands), "the front must not be reloaded")
        self.assertEqual(
            [c for c in self.calls() if c[0] == "exec" and "croccante-blue" in c], [],
            "blue must receive no control command at all",
        )

    def test_front_validation_failure_leaves_old_colour_untouched(self) -> None:
        self.set_state(
            {"croccante-blue": {"running": True, "health": "healthy"}},
            active="blue",
            front_to="blue",
        )
        result = self.run_script("deploy", nginx_t=1)
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("still relaying", result.stderr)
        self.assertIn("server croccante-blue:1935;", self.front_config())
        self.assertEqual(self.active(), "blue")
        self.assertTrue(self.containers()["croccante-blue"]["running"])
        self.assertFalse(
            any(c[0] == "exec" and "croccante-blue" in c for c in self.calls()),
            "blue must not receive any control command when validation fails",
        )

    def test_failed_open_on_new_colour_reopens_old_and_restores_front(self) -> None:
        self.set_state(
            {"croccante-blue": {"running": True, "health": "healthy"}},
            active="blue",
            front_to="blue",
        )
        result = self.run_script("deploy", fail="start:croccante-green")
        self.assertNotEqual(result.returncode, 0)
        self.assertEqual(self.active(), "blue")
        self.assertTrue(self.containers()["croccante-blue"]["running"])
        self.assertIn("server croccante-blue:1935;", self.front_config())
        blue_start_calls = [c for c in self.calls() if c and c[0] == "exec" and "croccante-blue" in c and "start" in c]
        self.assertTrue(blue_start_calls, "blue must reopen its destination keys")

    def test_rollback_returns_relay_to_blue_and_stops_green(self) -> None:
        self.set_state(
            {
                "croccante-blue": {"running": False, "health": "none"},
                "croccante-green": {"running": True, "health": "healthy"},
            },
            active="green",
            front_to="green",
        )
        result = self.run_script("rollback")
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        containers = self.containers()
        self.assertTrue(containers["croccante-blue"]["running"])
        self.assertFalse(containers["croccante-green"]["running"])
        self.assertEqual(self.active(), "blue")
        self.assertIn("server croccante-blue:1935;", self.front_config())
        release = self.call_index(lambda c: c[0] == "exec" and "croccante-green" in c and "stop" in c)
        open_blue = self.call_index(lambda c: c[0] == "exec" and "croccante-blue" in c and "start" in c)
        self.assertLess(release, open_blue)

    def test_manual_cutover_to_active_colour_is_a_no_op(self) -> None:
        self.set_state(
            {"croccante-blue": {"running": True, "health": "healthy"}},
            active="blue",
            front_to="blue",
        )
        result = self.run_script("cutover", "blue")
        self.assertEqual(result.returncode, 0)
        self.assertIn("nothing to do", result.stdout)
        self.assertEqual(self.calls(), [], "no docker call may be made for a no-op cutover")

    def test_rollback_without_a_previous_colour_fails_closed(self) -> None:
        self.set_state({"croccante-blue": {"running": True, "health": "healthy"}}, active="blue", front_to="blue")
        result = self.run_script("rollback")
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("no green container exists", result.stderr)

    def test_missing_inputs_stop_before_any_docker_call(self) -> None:
        self.set_state({}, active=None)
        result = self.run_script("deploy", env_drop=("BG_STREAM_ID",))
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("BG_STREAM_ID is not set", result.stderr)
        self.assertEqual(self.calls(), [])

    def test_preflight_names_every_missing_input_and_file(self) -> None:
        self.set_state({}, active=None)
        (self.root / "control-token").unlink(missing_ok=True)
        (self.root / "aws-credentials").unlink(missing_ok=True)
        result = self.run_script("deploy", env_drop=("BG_STREAM_ID", "AWS_REGION"))
        self.assertNotEqual(result.returncode, 0)
        for name in ("BG_STREAM_ID is not set", "AWS_REGION is not set",
                     f"missing or empty {self.root}/control-token", f"missing or empty {self.root}/aws-credentials"):
            self.assertIn(name, result.stderr)
        self.assertEqual(self.calls(), [])

    def test_a_colour_no_longer_receives_a_program_variable(self) -> None:
        self.assertNotIn("PROGRAM_ID", SCRIPT.read_text(encoding="utf-8"))

    def test_unknown_colour_and_usage_are_rejected(self) -> None:
        self.set_state({}, active=None)
        self.assertEqual(self.run_script("cutover", "purple").returncode, 1)
        self.assertEqual(self.run_script("nonsense").returncode, 2)

    def test_status_reports_both_colours_and_front(self) -> None:
        self.set_state(
            {"croccante-blue": {"running": True, "health": "healthy"}, "croccante-front": {"running": True, "health": "none"}},
            active="blue",
            front_to="blue",
        )
        result = self.run_script("status")
        self.assertEqual(result.returncode, 0)
        self.assertIn("active=blue", result.stdout)
        self.assertIn("croccante-blue running=true health=healthy", result.stdout)
        self.assertIn("croccante-green absent", result.stdout)
        self.assertIn("croccante-front running=true", result.stdout)


def load_control_call():
    spec = importlib.util.spec_from_file_location("control_call", CONTROL_CALL)
    module = importlib.util.module_from_spec(spec)
    assert spec.loader is not None
    spec.loader.exec_module(module)
    return module


class ControlCallTest(unittest.TestCase):
    def setUp(self) -> None:
        self.module = load_control_call()
        self.tmp = tempfile.TemporaryDirectory()
        token = Path(self.tmp.name) / "token"
        token.write_text("secret-token\n")
        self.module.TOKEN_FILE = str(token)

    def tearDown(self) -> None:
        self.tmp.cleanup()

    def response(self, status: int = 200, body: bytes = b"{}"):
        reply = MagicMock()
        reply.status = status
        reply.read.return_value = body
        context = MagicMock()
        context.__enter__.return_value = reply
        context.__exit__.return_value = False
        return context

    def test_import_puts_selection_with_command_id_then_checks_filler(self) -> None:
        calls = []

        def fake_urlopen(request, timeout):
            calls.append((request.get_method(), request.full_url, dict(request.header_items()), request.data))
            return self.response()

        selection = json.dumps({"version": "dest-1", "destinations": []}).encode()
        with patch.object(self.module.urllib.request, "urlopen", side_effect=fake_urlopen), patch.object(sys, "stdin") as stdin:
            stdin.buffer.read.return_value = selection
            self.module.main(["control_call.py", "import", "dest-1", "key-1", "7", "program-under-test"])
        self.assertEqual(calls[0][0], "PUT")
        self.assertTrue(calls[0][1].endswith("/destinations/dest-1"))
        body = json.loads(calls[0][3])
        self.assertEqual(body["commandId"], "key-1")
        self.assertEqual(calls[1][0], "GET")
        self.assertTrue(calls[1][1].endswith("/fillers/dest-1"))
        self.assertNotIn("Idempotency-key", calls[1][2])

    def test_start_sends_sequence_and_filler_version(self) -> None:
        calls = []

        def fake_urlopen(request, timeout):
            calls.append((request.get_method(), request.full_url, dict(request.header_items())))
            return self.response()

        with patch.object(self.module.urllib.request, "urlopen", side_effect=fake_urlopen), patch.object(sys, "stdin") as stdin:
            stdin.buffer.read.return_value = b'{"version":"dest-1","destinations":[]}'
            self.module.main(["control_call.py", "start", "dest-1", "key-2", "42", "program-under-test"])
        method, url, headers = calls[0]
        self.assertEqual(method, "POST")
        self.assertTrue(url.endswith("/session/start"))
        self.assertEqual(headers["X-command-sequence"], "42")
        self.assertEqual(headers["X-filler-version"], "dest-1")

    def test_http_error_reports_status_without_body_or_token(self) -> None:
        import urllib.error

        def failing(request, timeout):
            raise urllib.error.HTTPError(request.full_url, 409, "Conflict", {}, None)

        with patch.object(self.module.urllib.request, "urlopen", side_effect=failing), patch.object(sys, "stdin") as stdin:
            stdin.buffer.read.return_value = b"{}"
            with self.assertRaises(SystemExit) as raised:
                self.module.main(["control_call.py", "stop", "", "key-3", "9", "program-under-test"])
        message = str(raised.exception)
        self.assertIn("HTTP 409 Conflict", message)
        self.assertNotIn("secret-token", message)


    def run_main(self, argv, stdin=b"{}", urlopen=None):
        with patch.object(self.module.urllib.request, "urlopen", side_effect=urlopen or (lambda request, timeout: self.response())), \
                patch.object(sys, "stdin") as handle:
            handle.buffer.read.return_value = stdin
            return self.module.main(argv)

    def test_unreachable_control_api_is_reported_without_detail(self) -> None:
        def refused(request, timeout):
            raise ConnectionRefusedError("secret detail")

        with self.assertRaises(SystemExit) as raised:
            self.run_main(["c", "stop", "", "k", "1", "p"], urlopen=refused)
        self.assertEqual(str(raised.exception), "POST failed: control API unreachable (ConnectionRefusedError)")

    def test_empty_token_is_rejected(self) -> None:
        Path(self.module.TOKEN_FILE).write_text("\n")
        with self.assertRaises(SystemExit) as raised:
            self.run_main(["c", "stop", "", "k", "1", "p"])
        self.assertEqual(str(raised.exception), "control token is empty")

    def test_import_selection_must_be_an_object(self) -> None:
        with self.assertRaises(SystemExit) as raised:
            self.run_main(["c", "import", "v", "k", "1", "p"], stdin=b"[]")
        self.assertEqual(str(raised.exception), "selection is not a JSON object")

    def test_unknown_action_is_rejected(self) -> None:
        with self.assertRaises(SystemExit) as raised:
            self.run_main(["c", "explode", "v", "k", "1", "p"])
        self.assertEqual(str(raised.exception), "unknown action: explode")

    def test_script_entry_point_runs_main(self) -> None:
        import runpy

        from unittest.mock import mock_open

        with patch.object(sys, "argv", ["c", "explode", "v", "k", "1", "p"]), patch.object(sys, "stdin"), \
                patch("builtins.open", mock_open(read_data="token")), self.assertRaises(SystemExit) as raised:
            runpy.run_path(str(CONTROL_CALL), run_name="__main__")
        self.assertEqual(str(raised.exception), "unknown action: explode")


class FrontConfigTest(unittest.TestCase):
    def test_front_listens_on_1935_and_includes_the_active_upstream_file(self) -> None:
        config = (ROOT / "front" / "nginx.conf").read_text()
        self.assertIn("include /etc/nginx/croccante/active-upstream.conf;", config)
        self.assertIn("listen 1935;", config)
        self.assertIn("proxy_pass active;", config)

    def test_front_image_is_the_stock_nginx_with_the_stream_config(self) -> None:
        dockerfile = (ROOT / "front" / "Dockerfile").read_text()
        self.assertIn("FROM nginx:", dockerfile)
        self.assertIn("COPY nginx.conf /etc/nginx/nginx.conf", dockerfile)


if __name__ == "__main__":
    unittest.main()
