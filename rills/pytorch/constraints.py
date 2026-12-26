"""Prints pip constraints that hold PyTorch at the installed version.

Run while the image is built. torch and the packages built against it are
pinned as they are installed, whatever the image's tag says. Fails when
torch is not installed.
"""

import sys
from importlib.metadata import PackageNotFoundError, version

pins = []
for name in ("torch", "torchvision", "torchaudio"):
    try:
        pins.append("%s==%s" % (name, version(name)))
    except PackageNotFoundError:
        if name == "torch":
            sys.exit("constraints.py: torch is not installed")
print("\n".join(pins))
