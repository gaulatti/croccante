#!/usr/bin/env python3
"""Unit tests for the program monitor (livekit_monitor.py): the LiveKit Ingress API, the source choice and the feed.

Every dependency is a fake: the HTTP opener, the clock, sleep and ffmpeg. No socket or secret store is used.
"""

from __future__ import annotations

import base64
import hashlib
import hmac
import io
import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import livekit_monitor as monitor

SECRET = {"api_key": "fictional-key", "api_secret": "fictional-secret-that-is-long-enough-for-hs256"}


def decode(part: str) -> dict:
    return json.loads(base64.urlsafe_b64decode(part + "=" * (-len(part) % 4)))


class Opener:
    def __init__(self, answers):
        self.answers = list(answers)
        self.requests = []

    def __call__(self, request, timeout):
        self.requests.append(request)
        return io.BytesIO(json.dumps(self.answers.pop(0)).encode())


class TokenTest(unittest.TestCase):
    def test_signs_an_ingress_admin_token_only(self):
        token = monitor.admin_token("k", "s" * 40, 1000.0)
        header, claims, signature = token.split(".")
        self.assertEqual(decode(header), {"alg": "HS256", "typ": "JWT"})
        self.assertEqual(decode(claims), {"iss": "k", "nbf": 990, "exp": 1600, "video": {"ingressAdmin": True}})
        expected = hmac.new(b"s" * 40, f"{header}.{claims}".encode(), hashlib.sha256).digest()
        self.assertEqual(signature, monitor.b64url(expected))


class IngressClientTest(unittest.TestCase):
    def client(self, answers, secret=SECRET):
        opener = Opener(answers)
        return monitor.IngressClient("https://lk.example.test/", lambda: secret, opener, lambda: 1000.0), opener

    def test_reuses_the_monitor_ingress_of_the_room(self):
        client, opener = self.client([{"items": [
            {"name": "someone-else", "streamKey": "other"},
            {"name": "croccante-monitor-main", "streamKey": "abc"},
        ]}])
        self.assertEqual(client.stream_key("main"), "abc")
        request = opener.requests[0]
        self.assertEqual(request.full_url, "https://lk.example.test/twirp/livekit.Ingress/ListIngress")
        self.assertEqual(json.loads(request.data), {"room_name": "program-main"})
        self.assertTrue(request.get_header("Authorization").startswith("Bearer "))

    def test_creates_an_rtmp_ingress_in_the_program_room(self):
        client, opener = self.client([{}, {"stream_key": "new"}])
        self.assertEqual(client.stream_key("main"), "new")
        created = json.loads(opener.requests[1].data)
        self.assertEqual(created, {
            "input_type": 0,
            "name": "croccante-monitor-main",
            "room_name": "program-main",
            "participant_identity": "croccante-monitor",
            "participant_name": "On air",
        })

    def test_refuses_a_created_ingress_without_a_key(self):
        client, _ = self.client([{"items": []}, {}])
        with self.assertRaises(RuntimeError):
            client.stream_key("main")

    def test_refuses_incomplete_credentials_without_calling(self):
        client, opener = self.client([], {"api_key": "k"})
        with self.assertRaises(RuntimeError):
            client.stream_key("main")
        self.assertEqual(opener.requests, [])


class SourceTest(unittest.TestCase):
    def test_alana_while_admitted_else_the_pattern(self):
        with tempfile.TemporaryDirectory() as directory:
            programs = Path(directory)
            self.assertEqual(monitor.current_source("main", programs, "rtmp://p"), "rtmp://p")
            (programs / "main").mkdir()
            (programs / "main" / "publisher").write_text("ingest\n")
            self.assertEqual(monitor.current_source("main", programs, "rtmp://p"), "rtmp://127.0.0.1:1935/ingest/main")
            (programs / "main" / "publisher").write_text("other\n")
            self.assertEqual(monitor.current_source("main", programs, "rtmp://p"), "rtmp://p")


class FakeProcess:
    def __init__(self, polls, returncode=1, hang=False):
        self.polls = list(polls)
        self.returncode = returncode
        self.hang = hang
        self.terminated = self.killed = False

    def poll(self):
        return self.polls.pop(0) if self.polls else self.returncode

    def terminate(self):
        self.terminated = True

    def wait(self, timeout=None):
        if self.hang and not self.killed:
            raise subprocess.TimeoutExpired("ffmpeg", timeout)
        return self.returncode

    def kill(self):
        self.killed = True


class FakeClient:
    def __init__(self, keys):
        self.keys = list(keys)

    def stream_key(self, stream_id):
        key = self.keys.pop(0)
        if isinstance(key, Exception):
            raise key
        return key


class FeedTest(unittest.TestCase):
    def setUp(self):
        self.directory = tempfile.TemporaryDirectory()
        self.root = Path(self.directory.name)
        self.programs = self.root / "programs"
        self.sleeps = []
        self.now = [0.0]
        self.launched = []

    def tearDown(self):
        self.directory.cleanup()

    def feed(self, client, process_factory):
        def popen(args, env, stdin):
            self.launched.append((args, env))
            return process_factory()

        return monitor.Feed("main", "rtmp://ingress.test/x/", client, self.programs, "rtmp://pattern", self.root / "monitor",
                            popen=popen, sleep=self.sleeps.append, clock=lambda: self.now[0])

    def state(self):
        return (self.root / "monitor" / "main.state").read_text().strip()

    def test_sends_the_pattern_with_the_key_only_in_the_shim_environment(self):
        feed = self.feed(FakeClient(["secret-key"]), lambda: FakeProcess([None], returncode=0))
        self.now = [0.0]

        def clock():
            self.now[0] += 40
            return self.now[0]

        feed.clock = clock
        feed.run_once()
        args, env = self.launched[0]
        self.assertIn("rtmp://pattern", args)
        self.assertNotIn("secret-key", " ".join(args))
        self.assertEqual(env["CROCCANTE_DESTINATION_URL"], "rtmp://ingress.test/x/secret-key")
        self.assertEqual(env["LD_PRELOAD"], monitor.SHIM)
        self.assertEqual(self.state(), "pattern")
        self.assertEqual(feed.backoff, 1.0)  # ran 40 s: a reconnect, not a failure
        self.assertEqual(self.sleeps, [1])

    def test_switches_to_alana_when_she_publishes(self):
        process = FakeProcess([None, None], returncode=0)
        feed = self.feed(FakeClient(["k"]), lambda: process)

        def publish(_):
            (self.programs / "main").mkdir(parents=True, exist_ok=True)
            (self.programs / "main" / "publisher").write_text("ingest")

        feed.sleep = publish
        feed.run_once()
        self.assertTrue(process.terminated)
        feed.run_once()
        self.assertIn("rtmp://127.0.0.1:1935/ingest/main", self.launched[1][0])

    def test_kills_an_ffmpeg_that_will_not_stop(self):
        process = FakeProcess([None, None], hang=True)
        feed = self.feed(FakeClient(["k"]), lambda: process)
        feed.source = iter(["rtmp://pattern", "rtmp://pattern", "elsewhere"]).__next__
        feed.run_once()
        self.assertTrue(process.killed)

    def test_backs_off_and_forgets_the_key_after_a_quick_failure(self):
        feed = self.feed(FakeClient(["k1", "k2"]), lambda: FakeProcess([], returncode=1))
        feed.run_once()
        self.assertIsNone(feed.key)
        self.assertEqual(self.state(), "backoff")
        self.assertEqual(self.sleeps, [1.0])
        feed.run_once()
        self.assertEqual(self.launched[1][1]["CROCCANTE_DESTINATION_URL"], "rtmp://ingress.test/x/k2")
        self.assertEqual(self.sleeps, [1.0, 2.0])

    def test_backs_off_while_the_ingress_api_fails(self):
        feed = self.feed(FakeClient([OSError("down")] * 7), lambda: FakeProcess([]))
        for _ in range(7):
            feed.run_once()
        self.assertEqual(self.launched, [])
        self.assertEqual(self.sleeps, [1.0, 2.0, 4.0, 8.0, 16.0, 30.0, 30.0])
        self.assertEqual(self.state(), "backoff")


class ConfigurationTest(unittest.TestCase):
    full = {
        "CROCCANTE_MONITOR_STREAMS": " modoitaliano.tv , other ",
        "CROCCANTE_MONITOR_RTMP_URL": "rtmp://192.168.0.99:1936/x",
        "LIVEKIT_API_URL": "https://livekit.example.test",
        "LIVEKIT_KEY_SECRET_ID": "media/livekit/croccante",
    }

    def test_off_without_streams(self):
        self.assertIsNone(monitor.configuration({}))

    def test_reads_every_setting(self):
        streams, settings = monitor.configuration(self.full)
        self.assertEqual(streams, ["modoitaliano.tv", "other"])
        self.assertEqual(settings["LIVEKIT_KEY_SECRET_ID"], "media/livekit/croccante")

    def test_refuses_partial_or_invalid_configuration(self):
        for change in (
            {"CROCCANTE_MONITOR_STREAMS": "../x"},
            {"LIVEKIT_KEY_SECRET_ID": ""},
            {"CROCCANTE_MONITOR_RTMP_URL": "http://x"},
            {"LIVEKIT_API_URL": "http://x"},
        ):
            with self.subTest(change=change), self.assertRaises(ValueError):
                monitor.configuration({**self.full, **change})


if __name__ == "__main__":
    unittest.main()
