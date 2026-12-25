"""A recovered output stops reporting its last error (condell status lastError)."""

import re
import unittest
from pathlib import Path

SCRIPT = (Path(__file__).resolve().parents[1] / "relay-dest.sh").read_text()


class RelayErrorClearsTests(unittest.TestCase):
    def test_the_watchdog_clears_the_error_once_the_output_has_stayed_up(self):
        watchdog = SCRIPT[SCRIPT.index('while kill -0 "$ff"'):SCRIPT.index("watchdog=$!")]
        self.assertIn('alive=$((alive + 1))', watchdog)
        self.assertRegex(watchdog, re.escape('[ "$alive" -eq "${RELAY_ERROR_CLEAR_SECONDS:-10}" ] && rm -f "$ERROR_FILE"'))

    def test_a_failure_still_writes_the_error(self):
        self.assertIn('atomic_write "$ERROR_FILE" "output failed after', SCRIPT)


if __name__ == "__main__":
    unittest.main()
