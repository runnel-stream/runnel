"""Python clients of the credential compatibility matrix.

Run as `python3 compat.py boto3|google-auth [every_seconds] [for_seconds]`.
Like credcompat (main.go), it fetches the node's credentials every
every_seconds (default 20) for for_seconds (default 480) through the
library's default chain, in one process (so that the library's own cache
and refresh are what is tested), and prints one line per fetch:

    compat client=<name> at=<unix seconds> serial=<serial> expires=<unix seconds>
    compat client=<name> at=<unix seconds> error=<quoted message>
"""

import json
import re
import sys
import time

FAKE_TOKEN = re.compile(r"fake\.([A-Za-z0-9]+)\.([0-9]+)")
CLOUD_PLATFORM = "https://www.googleapis.com/auth/cloud-platform"


def boto3_fetcher():
    import boto3

    session = boto3.Session()

    def fetch():
        creds = session.get_credentials()
        if creds is None:
            raise RuntimeError("boto3 found no credentials")
        return creds.get_frozen_credentials().token

    return fetch


def google_auth_fetcher():
    import google.auth
    import google.auth.transport.requests

    creds, _ = google.auth.default(scopes=[CLOUD_PLATFORM])
    request = google.auth.transport.requests.Request()

    def fetch():
        creds.refresh(request)
        return creds.token

    return fetch


def line(name, at, text, err):
    head = "compat client=%s at=%d" % (name, int(at))
    if err is None:
        m = FAKE_TOKEN.search(text or "")
        if m:
            return "%s serial=%s expires=%s" % (head, m.group(1), m.group(2))
        err = "no fake.<serial>.<expiry> token in what the client returned"
    return "%s error=%s" % (head, json.dumps(str(err)))


def main(argv):
    if len(argv) < 2 or argv[1] not in ("boto3", "google-auth"):
        print("usage: compat.py boto3|google-auth [every_seconds] [for_seconds]", file=sys.stderr)
        return 2
    name = argv[1]
    every = float(argv[2]) if len(argv) > 2 else 20.0
    total = float(argv[3]) if len(argv) > 3 else 480.0
    fetch = boto3_fetcher() if name == "boto3" else google_auth_fetcher()
    end = time.time() + total
    while True:
        start = time.time()
        try:
            text, err = fetch(), None
        except Exception as e:  # any failure is a line, and the loop goes on
            text, err = None, "%s: %s" % (type(e).__name__, e)
        print(line(name, start, text, err), flush=True)
        nxt = start + every
        if nxt >= end:
            return 0
        time.sleep(max(0.0, nxt - time.time()))


if __name__ == "__main__":
    sys.exit(main(sys.argv))
