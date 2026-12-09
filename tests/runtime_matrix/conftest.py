"""Session twin for the runtime matrix: starts the source-built gateway on a
free port, unless ROBOTO_TWIN_URL points at an already-running twin."""

import json
import os
import pathlib
import socket
import subprocess
import time
import urllib.request

import pytest

REPO = pathlib.Path(__file__).resolve().parents[2]


def _binary() -> pathlib.Path:
    home_target = pathlib.Path.home() / ".cargo/target/release/robotocore-rust"
    for cand in (
        pathlib.Path(os.environ.get("CARGO_TARGET_DIR", REPO / "target"))
        / "release/robotocore-rust",
        REPO / "target/release/robotocore-rust",
        home_target,
    ):
        if cand.exists():
            return cand
    return home_target  # surfaced by the health-wait error, with a clear path


BINARY = _binary()


def _free_port() -> int:
    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    port = s.getsockname()[1]
    s.close()
    return port


def _start_twin(env_extra, force_local=False):
    if os.environ.get("ROBOTO_TWIN_URL") and not force_local:
        yield os.environ["ROBOTO_TWIN_URL"]
        return
    port = _free_port()
    env = dict(os.environ)
    env.update(env_extra)
    proc = subprocess.Popen(
        [str(BINARY), "--port", str(port)],
        env=env,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    url = f"http://127.0.0.1:{port}"
    try:
        deadline = time.time() + 20
        while time.time() < deadline:
            try:
                with urllib.request.urlopen(f"{url}/_robotocore/health", timeout=2) as r:
                    body = json.loads(r.read())
                if body.get("status") == "running":
                    break
            except Exception:
                time.sleep(0.2)
        else:
            raise RuntimeError("twin did not become healthy")
        yield url
    finally:
        proc.terminate()
        try:
            proc.wait(timeout=5)
        except subprocess.TimeoutExpired:
            proc.kill()


@pytest.fixture(scope="session")
def twin():
    """Default twin: label mode + nearest fallback (dev-host trade-off)."""
    yield from _start_twin({})


@pytest.fixture(scope="session")
def twin_fail():
    """Strict twin: missing executor fails loudly (degradation trio); enforce
    lifecycle mirrors AWS block dates. Always started from the source-built
    binary with its own env — ROBOTO_TWIN_URL containers do not carry
    ROBOTO_LAMBDA_MISSING_RUNTIME, so the strict-contract test must not
    short-circuit to them."""
    yield from _start_twin(
        {"ROBOTO_LAMBDA_MISSING_RUNTIME": "fail", "ROBOTO_LAMBDA_LIFECYCLE": "enforce"},
        force_local=True,
    )
