"""Every local module the image's Python imports must be copied into the image.

control-server.py imports handover, which the Dockerfile did not copy: the relay's control
server crashed at start on Helix (2026-12-24, ModuleNotFoundError: No module named 'handover').
"""
import glob
import os
import re
import unittest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


def _copied_modules():
    copied = set()
    with open(os.path.join(ROOT, "Dockerfile"), encoding="utf-8") as dockerfile:
        for line in dockerfile:
            if not line.startswith("COPY") or "--from" in line:
                continue
            for source in line.split()[1:-1]:
                for path in glob.glob(os.path.join(ROOT, source)):
                    copied.add(os.path.splitext(os.path.basename(path))[0])
    return copied


class ImageLocalModulesTest(unittest.TestCase):
    def test_every_imported_local_module_is_copied(self):
        local = {os.path.splitext(os.path.basename(p))[0] for p in glob.glob(os.path.join(ROOT, "*.py"))}
        copied = _copied_modules()
        missing = []
        for path in glob.glob(os.path.join(ROOT, "*.py")):
            module = os.path.splitext(os.path.basename(path))[0]
            if module not in copied:
                continue
            with open(path, encoding="utf-8") as source:
                imports = re.findall(r"^\s*(?:import|from)\s+([A-Za-z_]\w*)", source.read(), re.M)
            missing += [f"{module} imports {name}" for name in imports if name in local and name not in copied]
        self.assertEqual(missing, [])


if __name__ == "__main__":
    unittest.main()
