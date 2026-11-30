import json
import os
from datetime import datetime, timedelta, timezone

# ── Connections ──────────────────────────────────────────────
# stack-node: <PUBLIC_IP>:9094 (printed by infra/scripts/up.sh stack); Flink REST through infra/scripts/tunnel.sh flink
KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9094")
FLINK_URL               = os.getenv("FLINK_URL", "http://localhost:8081")
AWS_REGION              = os.getenv("AWS_REGION", "ap-southeast-1")
S3_BUCKET               = os.getenv("S3_BUCKET")  # unset (laptop): fraud-detection-<account id>, see infra/lake.py
GLUE_DATABASE           = os.getenv("GLUE_DATABASE", "fraud")
ATHENA_WORKGROUP        = os.getenv("ATHENA_WORKGROUP", "fraud-detection")

TRANSACTIONS_TOPIC     = "transactions"
RAW_TRANSACTIONS_TOPIC = "raw-transactions"
RULES_TOPIC        = "rules-updates"

# ── Run ──────────────────────────────────────────────────────
# GEN_* environment variables override the run parameters: the dashboard (dashboard/BE/routes/generator.py) sets them.
SEED               = int(os.getenv("GEN_SEED", "42"))
QUEUE_BUFFER_TICKS = 5
TPS_CONTROL_PATH   = "/tmp/tps_control"

# The simulated clock runs in Vietnam local time; timestamps are emitted in UTC.
LOCAL_TZ = timezone(timedelta(hours=7))

# Speed of the simulated clock: 1 tick = 1 real second = 1 / TICKS_PER_DAY of a simulated day.
#   60      demo           1 tick = 24 simulated minutes, 1 simulated day = 1 real minute
#   21,600  benchmark 6h   1 tick = 4 simulated seconds,  1 simulated day = 6 real hours
DEMO_TICKS_PER_DAY = 60
TICKS_PER_DAY = int(os.getenv("GEN_TICKS_PER_DAY", str(DEMO_TICKS_PER_DAY)))
if TICKS_PER_DAY <= 0 or 86_400 % TICKS_PER_DAY:
    raise SystemExit(f"GEN_TICKS_PER_DAY={TICKS_PER_DAY}: must divide 86,400 (a whole number of simulated seconds per tick)")
SIM_SPEED = 86_400 // TICKS_PER_DAY  # simulated seconds per real second

# Ticks sent before the run to warm Kafka/Flink up: decided by Flink but never written to the tables.
# In real seconds: 10 at demo speed, 2 minutes for a benchmark (10 ticks would only be 40 simulated seconds there).
WARMUP_TICKS = 10 if TICKS_PER_DAY == DEMO_TICKS_PER_DAY else 120

# Iceberg keeps every run and there is no run_id, so runs must never share simulated time. The simulated clock is a
# continuous function of real time (SIM_EPOCH at REAL_EPOCH, then SIM_SPEED x faster), and a run starts at the next
# local midnight after "now" on that clock: a later run always starts after an earlier one has ended.
SIM_EPOCH  = datetime(2026, 1, 1, tzinfo=LOCAL_TZ)
REAL_EPOCH = datetime(2026, 11, 26, tzinfo=timezone.utc)


def real_to_sim(real: datetime) -> datetime:
    return SIM_EPOCH + (real - REAL_EPOCH) * SIM_SPEED


def sim_to_real(sim: datetime) -> datetime:
    return REAL_EPOCH + (sim - SIM_EPOCH) / SIM_SPEED


def next_sim_midnight(real: datetime) -> datetime:
    sim = real_to_sim(real).astimezone(LOCAL_TZ)
    return sim.replace(hour=0, minute=0, second=0, microsecond=0) + timedelta(days=1)


# GEN_START_DATE=YYYY-MM-DD starts the run at that local midnight instead: the caller makes sure it comes after the
# previous run's simulated time (the dashboard checks it against the Iceberg tables). Required at another speed than
# the demo's: the automatic date comes from the clock above, which only holds at demo speed.
if not os.getenv("GEN_START_DATE") and TICKS_PER_DAY != DEMO_TICKS_PER_DAY:
    raise SystemExit(f"GEN_TICKS_PER_DAY={TICKS_PER_DAY} needs GEN_START_DATE=YYYY-MM-DD (after the previous run): "
                     f"the automatic start date only holds at demo speed ({DEMO_TICKS_PER_DAY})")
START_DATE = (datetime.fromisoformat(os.environ["GEN_START_DATE"]).replace(tzinfo=LOCAL_TZ)
              if os.getenv("GEN_START_DATE") else next_sim_midnight(datetime.now(timezone.utc)))

# Normal tx per tick (fraud comes on top and is not counted).
MIN_THROUGHPUT = int(os.getenv("GEN_MIN_TPS", "300"))
MAX_THROUGHPUT = int(os.getenv("GEN_MAX_TPS", "7000"))

# Load per local hour (00h..23h): 0 = MIN_THROUGHPUT, 1 = MAX_THROUGHPUT. Lunch peaks, nights are quiet.
HOUR_LOAD = [
    0.10, 0.04, 0.00, 0.00, 0.03, 0.12,  # 00-05
    0.35, 0.55, 0.70, 0.75, 0.82, 1.00,  # 06-11
    1.00, 0.80, 0.65, 0.62, 0.66, 0.75,  # 12-17
    0.80, 0.85, 0.75, 0.55, 0.35, 0.20,  # 18-23
]

# Each tick's normal tx count is drawn from Poisson(curve value), with this generator (not the global one), so the
# rest of the run stays reproducible. A fixed TPS (--tps / Set TPS) skips both the interpolation and the noise.
LOAD_SEED = SEED + 1

# ── Account pool ─────────────────────────────────────────────
# seed/accounts.parquet holds NUM_ACCOUNTS accounts (ACC_00000 .. ACC_2999999, in id order); a run uses the first
# GEN_ACTIVE_ACCOUNTS of them. Demo: 20,000 (~11 tx per account per simulated day); benchmark 6h: all 3M (~35M tx a
# day, the same ~11 per account). Familiar accounts are drawn inside blocks of FAMILIAR_BLOCK accounts, so any
# multiple of it is a closed pool (every familiar account of an active account is active).
NUM_ACCOUNTS    = int(os.getenv("GEN_NUM_ACCOUNTS", "3000000"))
ACTIVE_ACCOUNTS = int(os.getenv("GEN_ACTIVE_ACCOUNTS", "20000"))
FAMILIAR_BLOCK  = 20_000
if ACTIVE_ACCOUNTS > NUM_ACCOUNTS or (ACTIVE_ACCOUNTS % FAMILIAR_BLOCK and ACTIVE_ACCOUNTS != NUM_ACCOUNTS):
    raise SystemExit(f"GEN_ACTIVE_ACCOUNTS={ACTIVE_ACCOUNTS}: at most {NUM_ACCOUNTS:,} and a multiple of {FAMILIAR_BLOCK:,}")

PERSONA_WEIGHTS = {"STUDENT": 0.20, "EMPLOYEE": 0.55, "MERCHANT": 0.10, "RETIREE": 0.15}

# persona -> avg_amount_30d range (VND)
PERSONA_AVG_AMOUNT = {
    "STUDENT":  (100_000,   800_000),
    "EMPLOYEE": (500_000,   5_000_000),
    "MERCHANT": (3_000_000, 20_000_000),
    "RETIREE":  (300_000,   3_000_000),
}

KYC_LEVEL_WEIGHTS  = {"BASIC": 0.15, "BIOMETRIC_VERIFIED": 0.85}
KYC_STATUS_WEIGHTS = {"VERIFIED": 0.95, "PENDING": 0.02, "EXPIRED": 0.03}

# (share, min_age_days, max_age_days)
ACCOUNT_AGE_BUCKETS = [
    (0.95, 365, 3650),
    (0.04,  30,  365),
    (0.01,   1,   30),
]

FAMILIAR_ACCOUNTS_RANGE = (2, 8)


CITY_COORDS = {
    "Hanoi":     (21.0285, 105.8542),
    "HCM City":  (10.7626, 106.6602),
    "Da Nang":   (16.0544, 108.2022),
    "Can Tho":   (10.0452, 105.7469),
    "Hai Phong": (20.8449, 106.6881),
}
ACCOUNT_LOCATION_SPREAD_DEG = 0.15  # ~15km around the city center
TX_LOCATION_JITTER_DEG      = 0.01  # ~1km around the account's home

IP_PREFIX_POOL = ["14.232.208", "27.72.59", "42.112.211", "115.78.0", "203.113.128"]

# ── Merchants (P2M targets) ──────────────────────────────────
MCC_GROCERY    = "5411"
MCC_RESTAURANT = "5812"
MCC_RETAIL     = "5999"
MCC_FUEL       = "5541"
MCC_TELECOM    = "4814"
MCC_UTILITIES  = "4900"
MCC_GAMBLING   = "7995"  # gambling / betting
MCC_JEWELRY    = "5944"  # gold / jewelry: only the fraudsters' merchants, easy to resell for cash

# mcc -> share of merchant accounts
MERCHANT_MCC_WEIGHTS = {
    MCC_GROCERY:    0.25,
    MCC_RESTAURANT: 0.25,
    MCC_RETAIL:     0.15,
    MCC_FUEL:       0.10,
    MCC_TELECOM:    0.10,
    MCC_UTILITIES:  0.10,
    MCC_GAMBLING:   0.05,
}

# ── Normal traffic ───────────────────────────────────────────
# persona -> txn_type mix: TRANSFER is always the most common, BILL_PAY the least
TXN_TYPE_WEIGHTS = {
    "STUDENT":  {"TRANSFER": 0.45, "PAYMENT": 0.30, "WITHDRAWAL": 0.08, "TOPUP": 0.12, "BILL_PAY": 0.05},
    "EMPLOYEE": {"TRANSFER": 0.45, "PAYMENT": 0.28, "WITHDRAWAL": 0.10, "TOPUP": 0.10, "BILL_PAY": 0.07},
    "MERCHANT": {"TRANSFER": 0.55, "PAYMENT": 0.20, "WITHDRAWAL": 0.12, "TOPUP": 0.07, "BILL_PAY": 0.06},
    "RETIREE":  {"TRANSFER": 0.35, "PAYMENT": 0.25, "WITHDRAWAL": 0.22, "TOPUP": 0.10, "BILL_PAY": 0.08},
}

CHANNEL_WEIGHTS = {
    "TRANSFER":   {"MOBILE": 0.65, "IB": 0.25, "ATM": 0.10},
    "PAYMENT":    {"POS": 0.45, "QR": 0.40, "MOBILE": 0.15},
    "WITHDRAWAL": {"ATM": 1.00},
    "TOPUP":      {"MOBILE": 0.80, "IB": 0.20},
    "BILL_PAY":   {"MOBILE": 0.60, "IB": 0.40},
}

# ME2ME = the owner on both sides (own e-wallet, cash withdrawal)
COUNTERPARTY_WEIGHTS = {
    "TRANSFER":   {"P2P": 0.85, "ME2ME": 0.15},
    "PAYMENT":    {"P2M": 1.00},
    "WITHDRAWAL": {"ME2ME": 1.00},
    "TOPUP":      {"ME2ME": 0.60, "P2M": 0.40},
    "BILL_PAY":   {"P2M": 1.00},
}

# txn_type -> amount as a multiple of the account's avg_amount_7d
AMOUNT_MULTIPLIER = {"TRANSFER": 1.0, "PAYMENT": 0.4, "WITHDRAWAL": 0.8, "TOPUP": 0.2, "BILL_PAY": 0.5}
AMOUNT_SPREAD     = 0.4  # sigma of the log-normal noise around the expected amount
MIN_AMOUNT        = 10_000
# Normal amounts stay below the fraud thresholds (RAPID_FANOUT >= 50M), so labels stay clean
# (except the BIG_PURCHASE noise below, which is meant to overlap the ML fraud amounts).
MAX_NORMAL_AMOUNT = 45_000_000

FAMILIAR_TRANSFER_PROB = 0.70  # P2P transfers that go to one of the account's familiar accounts
CREDIT_CARD_PROB       = 0.30  # PAYMENTs made with a credit card; everything else is Debit

SESSION_MEDIAN_SEC  = 45.0
SESSION_SPREAD      = 0.5
MIN_NORMAL_SESSION  = 8.0  # above the SHORT_SESSION rule threshold
FAILED_LOGIN_WEIGHTS = {0: 0.92, 1: 0.06, 2: 0.02}
FAILED_PIN_WEIGHTS   = {0: 0.94, 1: 0.05, 2: 0.01}

# Noise: legit but unusual normal traffic, so no single signal separates the ML fraud (same as in training).
TRAVEL_START_PROB    = 0.007     # per account per simulated day: leaves on a 1-3 day business trip
TRAVEL_DAYS          = (1, 3)
TRAVEL_SPEED_KMH     = 500       # the account makes no transaction while on the way (stays under IMPOSSIBLE_TRAVEL)
PIN_FAIL_RATE        = 0.010     # tx where the owner types a wrong PIN 3 times first
BIG_PURCHASE_RATE    = 0.010     # TRANSFER / PAYMENT / BILL_PAY far above the usual amount (car, tuition, deposit)
BIG_PURCHASE_RATIO   = (15, 60)  # x avg_amount_30d, the same range as the ML fraud
BIG_PURCHASE_TYPES   = ("TRANSFER", "PAYMENT", "BILL_PAY")

# ── Fraud ────────────────────────────────────────────────────
# Fraud tx per normal tx, per local hour. Nights are quiet but riskier: owners are asleep and
# don't see the notifications, so the fraud share is much higher there.
FRAUD_RATIO_BY_HOUR = [
    0.025, 0.030, 0.030, 0.030, 0.025, 0.020,  # 00-05
    0.008, 0.005, 0.004, 0.004, 0.004, 0.003,  # 06-11
    0.003, 0.004, 0.004, 0.004, 0.004, 0.005,  # 12-17
    0.005, 0.005, 0.005, 0.006, 0.010, 0.015,  # 18-23
]

# Multiplies the whole FRAUD_RATIO_BY_HOUR curve (keeps its night / day shape).
FRAUD_SCALE = float(os.getenv("GEN_FRAUD_SCALE", "1.0"))

NIGHT_HOURS = range(0, 6)

# Relative share of each pattern's fraud txs. Night: account takeover; day: scams that trick the
# owner into paying a mule. The last 5 patterns are the ML ones (SCAM_TRANSFER: the owner sends the money
# himself, so only during the day).
SCENARIO_MIX = {
    "NIGHT": {
        "HIGH_AMOUNT_SINGLE": 1.0, "JAILBROKEN_DEVICE": 2.0, "SHORT_SESSION": 2.0, "NEW_DEVICE": 3.0,
        "BLACKLISTED_TARGET": 0.5, "IMPOSSIBLE_TRAVEL": 2.0, "RAPID_FANOUT": 3.0, "BRUTE_FORCE": 3.0,
        "SOFT_TAKEOVER": 3.0, "SCAM_TRANSFER": 0.0, "CARD_TAKEOVER": 1.0, "NEAR_BRUTE_FORCE": 2.0, "SLOW_DRAIN": 3.0,
    },
    "DAY": {
        "HIGH_AMOUNT_SINGLE": 2.0, "JAILBROKEN_DEVICE": 1.0, "SHORT_SESSION": 1.0, "NEW_DEVICE": 1.0,
        "BLACKLISTED_TARGET": 4.0, "IMPOSSIBLE_TRAVEL": 1.0, "RAPID_FANOUT": 1.0, "BRUTE_FORCE": 1.0,
        "SOFT_TAKEOVER": 1.0, "SCAM_TRANSFER": 4.0, "CARD_TAKEOVER": 3.0, "NEAR_BRUTE_FORCE": 1.0, "SLOW_DRAIN": 1.0,
    },
}

HIGH_AMOUNT_THRESHOLD = 1_000_000_000
SHORT_SESSION_SEC     = 7

BLACKLIST_PREFIX = "BL_ACC_"

IMPOSSIBLE_SPEED_KMH = 900
RAPID_FANOUT_TARGETS = 5
RAPID_FANOUT_AMOUNT  = (50_000_000, 300_000_000)
RAPID_FANOUT_WINDOW  = 120  # seconds
BRUTE_FORCE_MIN_FAILS   = 3
BRUTE_FORCE_BIG_AMOUNT  = 20_000_000

# ML patterns: same shapes as ml-training/notebooks/generate_training_data.ipynb, under every Rule/CEP threshold.
# ML fraud receivers look like ordinary accounts (ids above the pool's range), so the id never gives the label
# away: who they are is only known from the ground truth (raw_transactions.fraud_pattern)
MULE_ID_RANGE         = 9_000                                # reused in a cycle (long after the last use)
FRD_MULE_ID_START     = NUM_ACCOUNTS                         # ACC_3000000..ACC_3008999 mules
FRD_MERCHANT_ID_START = NUM_ACCOUNTS + MULE_ID_RANGE         # ACC_3009000.. merchants, merchant_id MER_3009000..
# Mules work in short campaigns, like rented accounts: a few collect from many victims for some hours, get emptied
# and dropped, then fresh ones take over. So an active mule receives far more than a normal account (target_receiving_3h).
ACTIVE_MULES        = 3
MULE_LIFETIME_H     = (6, 12)
N_FRD_MERCHANTS     = 300
ML_FRAUD_MAX_AMOUNT = 999_000_000    # just under the HIGH_AMOUNT_SINGLE rule

# pattern -> persona of the victim (the pool itself is ~55% EMPLOYEE, 20% STUDENT, 15% RETIREE, 10% MERCHANT)
VICTIM_PERSONA_WEIGHTS = {
    "SOFT_TAKEOVER":    {"RETIREE": 0.40, "EMPLOYEE": 0.35, "STUDENT": 0.15, "MERCHANT": 0.10},
    "SCAM_TRANSFER":    {"RETIREE": 0.50, "EMPLOYEE": 0.25, "STUDENT": 0.15, "MERCHANT": 0.10},
    "CARD_TAKEOVER":    {"RETIREE": 0.15, "EMPLOYEE": 0.55, "STUDENT": 0.20, "MERCHANT": 0.10},
    "NEAR_BRUTE_FORCE": {"RETIREE": 0.45, "EMPLOYEE": 0.30, "STUDENT": 0.15, "MERCHANT": 0.10},
    "SLOW_DRAIN":       {"RETIREE": 0.40, "EMPLOYEE": 0.25, "STUDENT": 0.05, "MERCHANT": 0.30},
}

# CARD_TAKEOVER: victim persona -> where the found card gets spent
CARD_MERCHANT_WEIGHTS = {
    "RETIREE":  {"JEWELRY": 0.45, "GAMBLING": 0.30, "SHOP": 0.25},
    "EMPLOYEE": {"JEWELRY": 0.25, "GAMBLING": 0.25, "SHOP": 0.50},
    "STUDENT":  {"JEWELRY": 0.10, "GAMBLING": 0.50, "SHOP": 0.40},
    "MERCHANT": {"JEWELRY": 0.35, "GAMBLING": 0.20, "SHOP": 0.45},
}

# Published to rules-updates at startup. GEN_RULES (a JSON list, set by the dashboard from its rule editor) replaces
# them; the dashboard starts from these defaults.
DEFAULT_RULES = [
    {"rule_id": "HIGH_AMOUNT_SINGLE", "field": "amount", "operator": "GT",
     "threshold": HIGH_AMOUNT_THRESHOLD, "action": "BLOCK", "enabled": True},
    {"rule_id": "JAILBROKEN_DEVICE", "field": "is_jailbroken", "operator": "EQ",
     "value": "true", "action": "BLOCK", "enabled": True},
    {"rule_id": "SHORT_SESSION", "field": "behavior.session_duration", "operator": "LT",
     "threshold": SHORT_SESSION_SEC, "action": "ALERT", "enabled": True},
    {"rule_id": "NEW_DEVICE", "field": "is_new_device", "operator": "EQ",
     "value": "true", "action": "ALERT", "enabled": True},
]
RULES = json.loads(os.environ["GEN_RULES"]) if os.getenv("GEN_RULES") else DEFAULT_RULES
