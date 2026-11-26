import math
import random
from collections import defaultdict
from datetime import datetime, timedelta

from src.generator.clock import Tick
from src.generator.normal import normal_amount
from src.generator.pool import Pool
from src.generator.transaction import account_target, build_tx, home_location, normal_behavior, pick
from src.settings import (
    ACTIVE_MULES, BLACKLIST_PREFIX, BRUTE_FORCE_BIG_AMOUNT, BRUTE_FORCE_MIN_FAILS, CARD_MERCHANT_WEIGHTS,
    FRD_MERCHANT_ID_START, FRD_MULE_ID_START, HIGH_AMOUNT_THRESHOLD, IMPOSSIBLE_SPEED_KMH, IP_PREFIX_POOL,
    MAX_NORMAL_AMOUNT, MCC_FUEL, MCC_GAMBLING, MCC_GROCERY, MCC_JEWELRY, MCC_RESTAURANT, MCC_RETAIL,
    ML_FRAUD_MAX_AMOUNT, MULE_ID_RANGE, MULE_LIFETIME_H, N_FRD_MERCHANTS, NIGHT_HOURS,
    RAPID_FANOUT_AMOUNT, RAPID_FANOUT_TARGETS, RAPID_FANOUT_WINDOW, SCENARIO_MIX, SHORT_SESSION_SEC,
    VICTIM_PERSONA_WEIGHTS,
)

EARTH_RADIUS_KM = 6371.0


def offset_latlon(lat: float, lon: float, distance_km: float, bearing_deg: float) -> tuple[float, float]:
    lat_r, bearing_r = math.radians(lat), math.radians(bearing_deg)
    angular = distance_km / EARTH_RADIUS_KM
    new_lat = math.asin(math.sin(lat_r) * math.cos(angular) + math.cos(lat_r) * math.sin(angular) * math.cos(bearing_r))
    new_lon = math.radians(lon) + math.atan2(math.sin(bearing_r) * math.sin(angular) * math.cos(lat_r),
                                             math.cos(angular) - math.sin(lat_r) * math.sin(new_lat))
    return math.degrees(new_lat), math.degrees(new_lon)


def stranger(victim: dict, pool: Pool) -> dict:
    return account_target(pool.random_account(exclude=victim["account_id"]))


def transfer(victim: dict, target: dict, event_dt, amount: int, pattern: str | None, **fields) -> dict:
    return build_tx(event_dt=event_dt, amount=amount, txn_type="TRANSFER", channel=random.choice(["MOBILE", "IB"]),
                    source=victim, counterparty_type="P2P", target=target, fraud_pattern=pattern, **fields)


def larger_than_usual(victim: dict) -> int:
    return min(MAX_NORMAL_AMOUNT, round(victim["avg_amount_7d"] * random.uniform(3, 10), -3))


# ── Caught by the Rule layer ─────────────────────────────────

# Fraud Pattern: one huge transfer, above the hard amount limit.
def high_amount_single(victim: dict, pool: Pool, tick: Tick) -> list[dict]:
    event_dt = tick.random_time()
    amount = random.randint(HIGH_AMOUNT_THRESHOLD // 1_000 + 1, 2 * HIGH_AMOUNT_THRESHOLD // 1_000) * 1_000
    return [transfer(victim, stranger(victim, pool), event_dt, amount, "HIGH_AMOUNT_SINGLE")]


# Fraud Pattern: transfer from a rooted / jailbroken phone (malware, remote-control apps).
def jailbroken_device(victim: dict, pool: Pool, tick: Tick) -> list[dict]:
    event_dt = tick.random_time()
    return [transfer(victim, stranger(victim, pool), event_dt, larger_than_usual(victim),
                     "JAILBROKEN_DEVICE", is_jailbroken=True)]


# Fraud Pattern: scripted / bot session, the transfer is done in a few seconds.
def short_session(victim: dict, pool: Pool, tick: Tick) -> list[dict]:
    event_dt = tick.random_time()
    behavior = {**normal_behavior(), "session_duration": round(random.uniform(1.0, SHORT_SESSION_SEC - 0.5), 1)}
    return [transfer(victim, stranger(victim, pool), event_dt, larger_than_usual(victim),
                     "SHORT_SESSION", behavior=behavior)]


# Fraud Pattern: account takeover, first transfer from a device the account has never used.
def new_device(victim: dict, pool: Pool, tick: Tick) -> list[dict]:
    event_dt = tick.random_time()
    return [transfer(victim, stranger(victim, pool), event_dt, larger_than_usual(victim),
                     "NEW_DEVICE", is_new_device=True)]


# ── Caught by the CEP layer ──────────────────────────────────

# Fraud Pattern: victim is tricked into sending money to a known mule account (BL_ACC_xxxxx, not in the pool).
def blacklisted_target(victim: dict, pool: Pool, tick: Tick) -> list[dict]:
    event_dt = tick.random_time()
    mule = {"target_account_id": f"{BLACKLIST_PREFIX}{random.randint(0, 99_999):05d}", "merchant_id": None, "mcc": None}
    return [transfer(victim, mule, event_dt, normal_amount(victim, "TRANSFER"), "BLACKLISTED_TARGET")]


# Fraud Pattern: the same account transacts from two places too far apart to travel between.
# Only the 2nd tx is fraud: the 1st is the real owner at home.
def impossible_travel(victim: dict, pool: Pool, tick: Tick) -> list[dict]:
    gap_s = random.uniform(60, 300)
    t1 = tick.sequence_start(gap_s)
    t2 = t1 + timedelta(seconds=gap_s)

    distance_km = IMPOSSIBLE_SPEED_KMH * gap_s / 3600 * 1.5  # 1.5x margin above the speed threshold
    lat, lon = offset_latlon(victim["home_lat"], victim["home_lon"], distance_km, random.uniform(0, 360))
    far_away = {
        "gps_lat":   round(lat, 6),
        "gps_lon":   round(lon, 6),
        "ip_prefix": random.choice([p for p in IP_PREFIX_POOL if p != victim["home_ip_prefix"]]),
    }
    return [
        transfer(victim, stranger(victim, pool), t1, normal_amount(victim, "TRANSFER"), None),
        transfer(victim, stranger(victim, pool), t2, normal_amount(victim, "TRANSFER"), "IMPOSSIBLE_TRAVEL",
                 location=far_away),
    ]


# Fraud Pattern: quickly drain somebody's account through several large transfers to different receivers.
def rapid_fanout(victim: dict, pool: Pool, tick: Tick) -> list[dict]:
    base = tick.sequence_start(RAPID_FANOUT_WINDOW)
    times = sorted(base + timedelta(seconds=random.uniform(0, RAPID_FANOUT_WINDOW)) for _ in range(RAPID_FANOUT_TARGETS))
    txs = [
        transfer(victim, stranger(victim, pool), t,
                 random.randint(RAPID_FANOUT_AMOUNT[0] // 1_000, RAPID_FANOUT_AMOUNT[1] // 1_000) * 1_000,
                 "RAPID_FANOUT")
        for t in times
    ]
    return txs


# Fraud Pattern: guess the password / PIN (3+ failures), then send a large amount out.
def brute_force(victim: dict, pool: Pool, tick: Tick) -> list[dict]:
    gap_s = random.uniform(30, 180)
    t1 = tick.sequence_start(gap_s)
    t2 = t1 + timedelta(seconds=gap_s)

    fails = random.randint(BRUTE_FORCE_MIN_FAILS, BRUTE_FORCE_MIN_FAILS + 2)
    failed_field = random.choice(["failed_login_count", "failed_pin_count"])
    probe = transfer(victim, stranger(victim, pool), t1, random.randint(10, 200) * 1_000, "BRUTE_FORCE",
                     behavior={**normal_behavior(), failed_field: fails})

    amount = random.randint(BRUTE_FORCE_BIG_AMOUNT // 1_000, 5 * BRUTE_FORCE_BIG_AMOUNT // 1_000) * 1_000
    cash_out = transfer(victim, stranger(victim, pool), t2, amount, "BRUTE_FORCE",
                        behavior={**normal_behavior(), "failed_login_count": 0, "failed_pin_count": 0})
    return [probe, cash_out]


# ── Caught by the ML layer ───────────────────────────────────
# Same shapes the model was trained on (ml-training/notebooks/generate_training_data.ipynb). Every pattern stays
# under the Rule/CEP thresholds (amount < 1B, session >= 8s, < 3 failed PIN/login, no 5-receiver fan-out, no
# impossible travel, never jailbroken), and each signal only shows up with some probability, so a few look normal.
# Receivers are the fraudsters' mules / merchants: ordinary-looking ids outside the pool. Multi-tx patterns last
# minutes to hours: the engine holds the later txs back until their tick comes.

SHOP_MCCS = [MCC_GROCERY, MCC_RESTAURANT, MCC_RETAIL, MCC_FUEL]
MERCHANT_KIND_MCCS = {"JEWELRY": [MCC_JEWELRY], "GAMBLING": [MCC_GAMBLING], "SHOP": SHOP_MCCS}

class MuleRing:
    """ACTIVE_MULES mules collect at any time; each works MULE_LIFETIME_H hours, then a fresh id replaces it."""

    def __init__(self) -> None:
        self.active: list[tuple[str, datetime]] = []  # (account id, retires at)
        self.next_index = 0
        self.now = None

    def pick(self, at: datetime, avoid: set[str] = frozenset()) -> dict:
        self.now = at if self.now is None else max(self.now, at)  # txs come roughly in time order
        self.active = [(m, end) for m, end in self.active if end > self.now]
        while len(self.active) < ACTIVE_MULES:
            mule = f"ACC_{FRD_MULE_ID_START + self.next_index % MULE_ID_RANGE:05d}"
            self.next_index += 1
            self.active.append((mule, self.now + timedelta(hours=random.uniform(*MULE_LIFETIME_H))))
        candidates = [m for m, _ in self.active if m not in avoid] or [m for m, _ in self.active]
        return {"target_account_id": random.choice(candidates), "merchant_id": None, "mcc": None}


MULES = MuleRing()

# fixed seed: the same merchants (and merchant MCCs) every run
frd_rng = random.Random("FRD_")
FRD_MERCHANTS = defaultdict(list)  # mcc -> merchant targets
for i in range(N_FRD_MERCHANTS):
    frd_mcc = frd_rng.choice(SHOP_MCCS + [MCC_GAMBLING, MCC_JEWELRY])
    frd_id = FRD_MERCHANT_ID_START + i
    FRD_MERCHANTS[frd_mcc].append(
        {"target_account_id": f"ACC_{frd_id:05d}", "merchant_id": f"MER_{frd_id:05d}", "mcc": frd_mcc})


def maybe(p: float) -> bool:
    return random.random() < p


def ml_amount(victim: dict, txn_type: str, low: float, high: float, p_big: float) -> int:
    if maybe(p_big):
        return min(ML_FRAUD_MAX_AMOUNT, round(victim["avg_amount_30d"] * random.uniform(low, high), -3))
    return normal_amount(victim, txn_type)


def pick_ip(victim: dict, p_foreign: float) -> str:
    if maybe(p_foreign):
        return random.choice([p for p in IP_PREFIX_POOL if p != victim["home_ip_prefix"]])
    return victim["home_ip_prefix"]


def home_with_ip(victim: dict, ip: str) -> dict:
    return {**home_location(victim), "ip_prefix": ip}


# Fraud Pattern: account takeover done slowly, like the owner would: one large transfer to a mule.
def soft_takeover(victim: dict, pool: Pool, tick: Tick) -> list[dict]:
    t = tick.random_time()
    return [transfer(victim, MULES.pick(t), t, ml_amount(victim, "TRANSFER", 15, 40, p_big=0.8),
                     "SOFT_TAKEOVER", location=home_with_ip(victim, pick_ip(victim, 0.75)), is_new_device=maybe(0.85))]


# Fraud Pattern: the owner is tricked (fake police, investment scam) and sends 1-3 transfers to the same mule
# from his own phone, kept on the line for minutes.
def scam_transfer(victim: dict, pool: Pool, tick: Tick) -> list[dict]:
    t = tick.random_time()
    mule = MULES.pick(t)
    txs = []
    for _ in range(random.randint(1, 3)):
        behavior = {**normal_behavior(), "session_duration": round(random.uniform(180, 600), 1)} if maybe(0.8) else None
        txs.append(transfer(victim, mule, t, ml_amount(victim, "TRANSFER", 15, 60, p_big=0.8), "SCAM_TRANSFER",
                            behavior=behavior))
        t += timedelta(minutes=random.uniform(5, 40))
    return txs


# Fraud Pattern: a found / stolen card (mostly credit) spent 3-8 times within a few hours away from home,
# at gold shops, online betting or resellable goods depending on whose card it is.
def card_takeover(victim: dict, pool: Pool, tick: Tick) -> list[dict]:
    t = tick.random_time()
    card_type = "Credit" if maybe(0.8) else "Debit"
    far_from_home = maybe(0.7)
    txs = []
    for _ in range(random.randint(3, 8)):
        mcc = random.choice(MERCHANT_KIND_MCCS[pick(CARD_MERCHANT_WEIGHTS[victim["persona"]])])
        location = home_location(victim)
        if far_from_home:
            lat, lon = offset_latlon(victim["home_lat"], victim["home_lon"], random.uniform(3, 15), random.uniform(0, 360))
            location.update(gps_lat=round(lat, 6), gps_lon=round(lon, 6))
        if maybe(0.6):
            location["ip_prefix"] = random.choice(IP_PREFIX_POOL)
        txs.append(build_tx(event_dt=t, amount=ml_amount(victim, "PAYMENT", 15, 25, p_big=0.75), txn_type="PAYMENT",
                            channel="MOBILE" if mcc == MCC_GAMBLING else "POS", source=victim, card_type=card_type,
                            counterparty_type="P2M", target=random.choice(FRD_MERCHANTS[mcc]), location=location,
                            fraud_pattern="CARD_TAKEOVER"))
        t += timedelta(minutes=random.uniform(10, 50))
    return txs


# Fraud Pattern: PIN guessed in 1-2 tries (just under BRUTE_FORCE), then one large transfer to a mule.
def near_brute_force(victim: dict, pool: Pool, tick: Tick) -> list[dict]:
    behavior = ({**normal_behavior(), "failed_pin_count": random.randint(1, BRUTE_FORCE_MIN_FAILS - 1)}
                if maybe(0.9) else None)
    t = tick.random_time()
    return [transfer(victim, MULES.pick(t), t, ml_amount(victim, "TRANSFER", 15, 40, p_big=0.8),
                     "NEAR_BRUTE_FORCE", behavior=behavior, is_new_device=maybe(0.8))]


# Fraud Pattern: drain the account through 3-4 transfers to different mules, 10-45 min apart, too slow and too
# few for RAPID_FANOUT.
def slow_drain(victim: dict, pool: Pool, tick: Tick) -> list[dict]:
    t = tick.random_time()
    ip = pick_ip(victim, 0.5)
    new_device = maybe(0.5)
    txs, used = [], set()
    for k in range(random.randint(3, 4)):
        mule = MULES.pick(t, avoid=used)  # a different mule each time, as long as one is active
        used.add(mule["target_account_id"])
        txs.append(transfer(victim, mule, t, ml_amount(victim, "TRANSFER", 15, 30, p_big=0.8), "SLOW_DRAIN",
                            location=home_with_ip(victim, ip), is_new_device=new_device and k == 0))
        t += timedelta(minutes=random.uniform(10, 45))
    return txs


SCENARIOS = {
    "HIGH_AMOUNT_SINGLE": high_amount_single,
    "JAILBROKEN_DEVICE":  jailbroken_device,
    "SHORT_SESSION":      short_session,
    "NEW_DEVICE":         new_device,
    "BLACKLISTED_TARGET": blacklisted_target,
    "IMPOSSIBLE_TRAVEL":  impossible_travel,
    "RAPID_FANOUT":       rapid_fanout,
    "BRUTE_FORCE":        brute_force,
    "SOFT_TAKEOVER":      soft_takeover,
    "SCAM_TRANSFER":      scam_transfer,
    "CARD_TAKEOVER":      card_takeover,
    "NEAR_BRUTE_FORCE":   near_brute_force,
    "SLOW_DRAIN":         slow_drain,
}

# fraud txs one run of the scenario emits (on average); dividing by it turns SCENARIO_MIX (a share of fraud txs)
# into a pick weight, so multi-tx scenarios are picked less often
FRAUD_TXS_PER_RUN = {
    "RAPID_FANOUT": RAPID_FANOUT_TARGETS, "BRUTE_FORCE": 2,
    "SCAM_TRANSFER": 2, "CARD_TAKEOVER": 5.5, "SLOW_DRAIN": 3.5,
}


def random_scenario(hour: int) -> str:
    mix = SCENARIO_MIX["NIGHT" if hour in NIGHT_HOURS else "DAY"]
    names = list(mix)
    weights = [mix[name] / FRAUD_TXS_PER_RUN.get(name, 1) for name in names]
    return random.choices(names, weights=weights)[0]


# ML patterns target the personas they hit in real life (e.g. retirees for scams); the others pick anyone.
def pick_victim(scenario: str, pool: Pool) -> dict:
    if scenario in VICTIM_PERSONA_WEIGHTS:
        return random.choice(pool.by_persona[pick(VICTIM_PERSONA_WEIGHTS[scenario])])
    return random.choice(pool.accounts)
