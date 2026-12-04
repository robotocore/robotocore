"""IMDS (instance metadata) surface — the fork's moto/instance_metadata
mirror. Paths ride by shape (no sig, no service marker); the fork
serves the link-local base but answers /latest/… on the harness host
too.

The moto side can crash on unsupported paths (werkzeug 500) — the
assertions below ride only the modelled rows that both engines serve.
"""

import os

import requests

ENDPOINT_URL = os.environ.get("ENDPOINT_URL", "http://localhost:4566").rstrip("/")


def _get(path: str) -> requests.Response:
    return requests.get(f"{ENDPOINT_URL}{path}", timeout=10)


def test_imds_token_and_root():
    token = _get("/latest/api/token")
    assert token.status_code == 200 and token.text == "fake-imdsv2-token"
    root = _get("/latest/meta-data/")
    assert root.status_code == 200 and root.text == "iam"


def test_imds_map_members():
    assert _get("/latest/meta-data/instance-id").text == "i-fake"
    assert _get("/latest/meta-data/placement/availability-zone").text == "us-east-1a"
    assert _get("/latest/meta-data/local-ipv4").text == "127.0.0.1"


def test_imds_security_credentials():
    catalog = _get("/latest/meta-data/iam")
    assert catalog.status_code == 200
    body = catalog.json()
    role = body["security-credentials"]["default-role"]
    assert role["AccessKeyId"] == "test-key"
    assert role["SecretAccessKey"] == "test-secret-key"
    assert role["Token"] == "test-session-token"
    assert role["Expiration"].endswith("Z")

    listing = _get("/latest/meta-data/iam/security-credentials/")
    assert listing.status_code == 200 and listing.text == "default-role"

    credentials = _get("/latest/meta-data/iam/security-credentials/default-role")
    assert credentials.status_code == 200
    assert credentials.json()["AccessKeyId"] == "test-key"


def test_imds_unknown_path_answers_the_fork_crash():
    # moto raises NotImplementedError → werkzeug serves a 500 crash
    # html; the twin mirrors it.
    resp = _get("/latest/meta-data/never-possible-path")
    assert resp.status_code == 500
    assert "Internal Server Error" in resp.text
