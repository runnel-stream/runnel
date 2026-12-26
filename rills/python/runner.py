"""The python rill's runner.

Reads the node's config (/runnel/config.json, or the path given as the
first argument), installs the configured packages into a venv under the
temporary directory, and runs the configured code with the node's stdin,
stdout and stderr, exiting with its exit code.

A package is a name with optional extras and version specifiers
(requests, pandas>=2,<3, Flask[async]~=3.0). URLs, paths, environment
markers and pip options are refused, so the config cannot pass pip
anything but package names.
"""

import json
import os
import re
import subprocess
import sys
import tempfile

CONFIG = "/runnel/config.json"
MAX_PACKAGES = 100
MAX_SPEC = 200

# Where the node's credentials are served, kept from pip so that a package's
# build script does not find them in its environment. Defence in depth, not
# isolation: the token files stay readable, and an installed package runs
# with the credentials once the code imports it.
CREDENTIAL_ENV = frozenset((
    "AWS_CONTAINER_CREDENTIALS_FULL_URI",
    "AWS_CONTAINER_AUTHORIZATION_TOKEN",
    "GCE_METADATA_HOST",
    "GCE_METADATA_IP",
    "GCE_METADATA_ROOT",
    "RUNNEL_BROKER_ADDR",
    "RUNNEL_CREDENTIALS",
))

_NAME = r"[A-Za-z0-9](?:[A-Za-z0-9._-]*[A-Za-z0-9])?"
_VERSION = r"[A-Za-z0-9.*+!_-]+"
_SPEC = r"(?:===|==|!=|~=|<=|>=|<|>)\s*" + _VERSION
PACKAGE = re.compile(
    r"^" + _NAME
    + r"(?:\[" + _NAME + r"(?:\s*,\s*" + _NAME + r")*\])?"
    + r"(?:\s*" + _SPEC + r"(?:\s*,\s*" + _SPEC + r")*)?$"
)


def fail(msg):
    sys.stderr.write("python: " + msg + "\n")
    sys.exit(1)


def read_config(path):
    try:
        with open(path, encoding="utf-8") as f:
            text = f.read()
    except FileNotFoundError:
        text = ""
    except OSError as e:
        fail("config: %s" % e)
    if not text.strip():
        fail("config: code is required")
    try:
        cfg = json.loads(text)
    except ValueError as e:
        fail("config %s: %s" % (path, e))
    if not isinstance(cfg, dict):
        fail("config: not a JSON object")
    unknown = sorted(set(cfg) - {"code", "packages"})
    if unknown:
        fail('config: unknown field "%s"' % unknown[0])
    code = cfg.get("code")
    if not isinstance(code, str) or not code.strip():
        fail("config: code is required (a string of Python)")
    packages = cfg.get("packages", [])
    if packages is None:
        packages = []
    if not isinstance(packages, list):
        fail("config: packages must be a list of package names")
    if len(packages) > MAX_PACKAGES:
        fail("config: packages lists %d, at most %d" % (len(packages), MAX_PACKAGES))
    for i, p in enumerate(packages):
        if not isinstance(p, str):
            # It may hold a password: it is not shown.
            fail("config: packages[%d] is not a string" % i)
        if len(p) > MAX_SPEC or not PACKAGE.fullmatch(p):
            if "://" in p or "@" in p:
                # It may hold a password: it is not shown.
                fail(
                    "config: packages[%d]: a package given as a URL or with "
                    "credentials is refused; name a PyPI package" % i
                )
            fail(
                "config: packages[%d] %s is not a package name with optional "
                "extras and version specifiers (such as pandas>=2,<3); URLs, "
                "paths, markers and pip options are not allowed" % (i, json.dumps(p))
            )
    return code, packages


def install(packages):
    """Makes a venv with packages and returns its interpreter."""
    venv = os.path.join(tempfile.gettempdir(), "runnel-venv")
    py = os.path.join(venv, "bin", "python")
    if not os.path.exists(py):
        r = subprocess.run([sys.executable, "-m", "venv", venv], stdout=sys.stderr)
        if r.returncode != 0:
            fail("making the venv %s failed (exit %d)" % (venv, r.returncode))
    # pip's output goes to stderr: stdout is the node's output. "--"
    # ends pip's options; the specs were checked above anyway.
    cmd = [py, "-m", "pip", "install", "--no-input", "--disable-pip-version-check", "--"] + packages
    sys.stderr.write("python: pip install %s\n" % " ".join(packages))
    sys.stderr.flush()
    env = {k: v for k, v in os.environ.items() if k not in CREDENTIAL_ENV}
    r = subprocess.run(cmd, stdin=subprocess.DEVNULL, stdout=sys.stderr, env=env)
    if r.returncode != 0:
        fail("pip install failed (exit %d)" % r.returncode)
    return py


def main():
    path = sys.argv[1] if len(sys.argv) > 1 else CONFIG
    code, packages = read_config(path)
    py = install(packages) if packages else sys.executable
    fd, script = tempfile.mkstemp(prefix="rill-", suffix=".py")
    with os.fdopen(fd, "w", encoding="utf-8") as f:
        f.write(code)
    sys.stdout.flush()
    sys.stderr.flush()
    # The code replaces this process: signals reach it, and its exit code
    # is the node's.
    os.execv(py, [py, "-u", script])


if __name__ == "__main__":
    main()
