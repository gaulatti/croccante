"""A program can be built over a read-only fillers volume (Helix mounts it read-only)."""

import os
import stat
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from filler_store import FillerStore  # noqa: E402


class ReadOnlyFillerRootTests(unittest.TestCase):
    def test_constructing_a_store_writes_nothing(self):
        with tempfile.TemporaryDirectory() as root:
            os.chmod(root, stat.S_IRUSR | stat.S_IXUSR)
            try:
                store = FillerStore(Path(root), "modoitaliano.tv")
                self.assertFalse(store.program_root.exists())
                store.cleanup(None)  # nothing prepared yet: nothing to clean, no error
            finally:
                os.chmod(root, stat.S_IRWXU)


if __name__ == "__main__":
    unittest.main()
