"""Simulated clock: speed (GEN_TICKS_PER_DAY), load curve interpolation and Poisson noise.

settings.py reads the environment when imported, so each speed is checked in its own interpreter.
"""
import json
import os
import random
import statistics
import subprocess
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]


def run(code: str, **env) -> subprocess.CompletedProcess:
    return subprocess.run([sys.executable, "-c", code], cwd=ROOT, capture_output=True, text=True,
                          env={**os.environ, **env})


SPAN = """
import json
from datetime import timedelta
from src.generator.clock import TICK_SPAN, Tick
from src.settings import START_DATE, TICKS_PER_DAY, WARMUP_TICKS
print(json.dumps({"span": TICK_SPAN.total_seconds(), "next_day": Tick.at(TICKS_PER_DAY).start.isoformat(),
                  "expected": (START_DATE + timedelta(days=1)).isoformat(), "warmup": WARMUP_TICKS}))
"""


@pytest.mark.parametrize("ticks_per_day, span, warmup", [("60", 1440.0, 10), ("21600", 4.0, 120)])
def test_tick_span_per_speed(ticks_per_day, span, warmup):
    out = run(SPAN, GEN_TICKS_PER_DAY=ticks_per_day, GEN_START_DATE="2031-03-01")
    assert out.returncode == 0, out.stderr
    got = json.loads(out.stdout)
    assert got["span"] == span
    assert got["next_day"] == got["expected"]      # tick TICKS_PER_DAY starts exactly at the next local midnight
    assert got["warmup"] == warmup


def test_benchmark_speed_needs_a_start_date():
    env = {k: v for k, v in os.environ.items() if k != "GEN_START_DATE"}
    out = subprocess.run([sys.executable, "-c", "import src.settings"], cwd=ROOT, capture_output=True, text=True,
                         env={**env, "GEN_TICKS_PER_DAY": "21600"})
    assert out.returncode != 0
    assert "GEN_START_DATE" in out.stderr


def test_speed_must_divide_a_day():
    out = run("import src.settings", GEN_TICKS_PER_DAY="7", GEN_START_DATE="2031-03-01")
    assert out.returncode != 0
    assert "86,400" in out.stderr


# the demo speed in this interpreter (conftest.py sets no GEN_* variable)
from src.generator.clock import load_at, poisson  # noqa: E402
from src.settings import HOUR_LOAD, LOCAL_TZ  # noqa: E402


def test_load_is_interpolated_between_hours():
    from datetime import datetime
    day = datetime(2031, 3, 1, tzinfo=LOCAL_TZ)
    assert load_at(day.replace(hour=6)) == pytest.approx(HOUR_LOAD[6])
    assert load_at(day.replace(hour=6, minute=30)) == pytest.approx((HOUR_LOAD[6] + HOUR_LOAD[7]) / 2)
    # no step at the hour boundary: one second before 07:00 is (almost) HOUR_LOAD[7]
    assert load_at(day.replace(hour=6, minute=59, second=59)) == pytest.approx(HOUR_LOAD[7], abs=1e-3)
    assert load_at(day.replace(hour=23, minute=30)) == pytest.approx((HOUR_LOAD[23] + HOUR_LOAD[0]) / 2)


@pytest.mark.parametrize("lam", [12.0, 1612.8, 3000.0])
def test_poisson_mean_and_spread(lam):
    rng = random.Random(42)
    draws = [poisson(lam, rng) for _ in range(900)]
    # 900 draws: the mean is within ~4 standard errors, the spread close to sqrt(lam)
    assert abs(statistics.fmean(draws) - lam) < 4 * (lam / 900) ** 0.5
    assert statistics.pstdev(draws) == pytest.approx(lam ** 0.5, rel=0.15)


def test_poisson_is_reproducible():
    assert [poisson(1500, random.Random(7)) for _ in range(5)] == [poisson(1500, random.Random(7)) for _ in range(5)]
