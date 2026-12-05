"""V4 against aggr-server's own connector code: recorded Binance/Bybit/Bitget liquidation
messages go through binance_futures.js / bybit.js / bitget.js and the bar builder
(deploy/aggflows/tests).
Runs only where Docker and the aggflows-aggr:aed6102 image exist (local dev)."""

from __future__ import annotations

import shutil
import subprocess
from pathlib import Path

import pytest

ROOT = Path(__file__).parents[1]
IMAGE = "aggflows-aggr:aed6102"


def _image_available() -> bool:
    if shutil.which("docker") is None:
        return False
    r = subprocess.run(["docker", "image", "inspect", IMAGE], capture_output=True, check=False)
    return r.returncode == 0


@pytest.mark.skipif(not _image_available(), reason=f"needs docker and the {IMAGE} image")
def test_v4_liquidation_side_in_aggr_server() -> None:
    tests = ROOT / "deploy" / "aggflows" / "tests"
    conf = ROOT / "deploy" / "aggflows" / "aggr.config.json"
    r = subprocess.run(
        [
            "docker",
            "run",
            "--rm",
            "--network",
            "none",
            "-v",
            f"{tests}:/t:ro",
            "-v",
            f"{conf}:/app/config.json:ro",
            IMAGE,
            "node",
            "/t/v4-liquidations.js",
        ],
        capture_output=True,
        text=True,
        timeout=120,
        check=False,
    )
    assert r.returncode == 0, r.stdout + r.stderr
    assert "V4: 11/11 passed" in r.stdout
