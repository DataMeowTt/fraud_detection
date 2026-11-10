import os
from datetime import datetime, timezone

NUM_ACCOUNTS = 20_000

KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:29092")
KAFKA_TOPIC = "transactions"
RULES_TOPIC = "rules-updates"

TPS         = 5000
START_DATE  = datetime(2026, 1, 1, 14, 0, 0, tzinfo=timezone.utc)

QUEUE_BUFFER_SECONDS = 5
TPS_CONTROL_PATH     = "/tmp/tps_control"

# published at startup, together with one BLOCK rule per account_blacklist entry
DEFAULT_RULES = [
    {"rule_id":   "AMOUNT_THRESHOLD",
     "field":     "amount",
     "operator":  "GT",
     "threshold": 1_000_000_000,
     "action":    "BLOCK",
     "enabled":   True},
]

FRAUD_RATIO = 0.02  

WINDOWS = [
    ( 0 * 3600,  3600),  # 14:00-15:00
    ( 1 * 3600,  3600),  # 15:00-16:00
    ( 2 * 3600,  3600),  # 16:00-17:00
    ( 3 * 3600,  3600),  # 17:00-18:00
    ( 4 * 3600,  3600),  # 18:00-19:00
    ( 5 * 3600,  3600),  # 19:00-20:00
    ( 6 * 3600,  3600),  # 20:00-21:00
    ( 7 * 3600,  3600),  # 21:00-22:00
    ( 8 * 3600,  3600),  # 22:00-23:00
    ( 9 * 3600,  3600),  # 23:00-00:00
    (10 * 3600,  3600),  # 00:00-01:00
    (11 * 3600, 14400),  # 01:00-05:00  (4h)
    (15 * 3600,  3600),  # 05:00-06:00
    (16 * 3600,  3600),  # 06:00-07:00
    (17 * 3600,  3600),  # 07:00-08:00
    (18 * 3600,  3600),  # 08:00-09:00
    (19 * 3600,  3600),  # 09:00-10:00
    (20 * 3600,  3600),  # 10:00-11:00
    (21 * 3600,  3600),  # 11:00-12:00
    (22 * 3600,  3600),  # 12:00-13:00
    (23 * 3600,  3600),  # 13:00-14:00
]

SEGMENT_WEIGHTS = {"RETAIL": 0.85, "SME": 0.10, "PRIORITY": 0.05}

# segment -> (avg_amount range, daily_limit range, occupations)
SEGMENT_PROFILES = {
    "RETAIL": (
        (300_000, 2_000_000), (50_000_000, 100_000_000),
        ["STUDENT", "OFFICE_WORKER", "FREELANCER", "WORKER", "TEACHER", "HEALTHCARE", "RETIRED", "HOMEMAKER"],
    ),
    "SME": (
        (5_000_000, 50_000_000), (500_000_000, 2_000_000_000),
        ["BUSINESS_OWNER", "TRADER"],
    ),
    "PRIORITY": (
        (10_000_000, 100_000_000), (1_000_000_000, 5_000_000_000),
        ["EXECUTIVE", "BUSINESS_OWNER", "PROFESSIONAL"],
    ),
}
MONTHLY_LIMIT_MULTIPLIER = 20

# QD 2345/QD-NHNN: accounts without biometric verification are capped at 20M VND/day.
# Only RETAIL can be BASIC — SME/PRIORITY are onboarded at a branch with full KYC.
KYC_BASIC_PROB_RETAIL = 0.15
BASIC_DAILY_LIMIT     = 20_000_000
KYC_STATUS_WEIGHTS    = {"VERIFIED": 0.95, "PENDING": 0.02, "EXPIRED": 0.03}

# (ratio, min_age_days, max_age_days) relative to START_DATE
ACCOUNT_AGE_BUCKETS = [
    (0.95, 365, 3650),
    (0.04,  30,  365),
    (0.01,   1,   30),
]

# Mules: freshly opened RETAIL accounts that receive scam proceeds. Part of NUM_ACCOUNTS.
NUM_MULES             = 100
MULE_AGE_DAYS         = (1, 14)
MULE_KYC_BASIC_PROB   = 0.8
MULE_BLACKLISTED_PROB = 0.6   # the rest are undiscovered — only detectable via profile signals

BLACKLIST_ID_PREFIX      = "BL_"   # blacklisted mules are seeded as BL_ACC_xxxxx in both tables
BLACKLIST_SOURCE_WEIGHTS = {"POLICE": 0.5, "INTERNAL": 0.5}
BLACKLIST_REASONS        = ["SCAM_REPORT", "MONEY_MULE", "IMPERSONATION"]

CITY_COORDS = {
    "Hanoi":     (21.0285, 105.8542),
    "HCM City":  (10.7626, 106.6602),
    "Da Nang":   (16.0544, 108.2022),
    "Can Tho":   (10.0452, 105.7469),
    "Hai Phong": (20.8449, 106.6881),
}
ACCOUNT_LOCATION_SPREAD_DEG = 0.15   # spread of individual accounts around their city center (~15km)
TX_LOCATION_JITTER_DEG      = 0.01   # per-tx GPS jitter around the account's home point (~1km)

IP_PREFIX_POOL = ["14.232.208", "27.72.59", "42.112.211", "115.78.0", "203.113.128"]

DEVICE_OS_POOL = ["iOS 17.4", "iOS 18.2", "Android 13", "Android 14", "Android 15"]
IS_ROOTED_PROB = 0.02

CHANNELS        = ["MOBILE_BANKING", "ATM", "POS", "ONLINE_BANKING", "QR_CODE"]
CHANNEL_WEIGHTS = [0.40,             0.15,  0.20,  0.15,             0.10]

# channel -> (payment_method options, weights)
CHANNEL_PAYMENT_METHODS = {
    "MOBILE_BANKING":  (["NAPAS_247", "INTERNAL_TRANSFER"], [0.6, 0.4]),
    "ATM":             (["INTERNAL_TRANSFER"],              [1.0]),
    "POS":             (["VISA", "MASTERCARD"],             [0.5, 0.5]),
    "ONLINE_BANKING":  (["NAPAS_247", "INTERNAL_TRANSFER"], [0.5, 0.5]),
    "QR_CODE":         (["VIETQR"],                         [1.0]),
}

PIN_RETRY_WEIGHTS         = {0: 0.85, 1: 0.10, 2: 0.04, 3: 0.01}
SESSION_DURATION_MEAN_SEC = 5.0
SESSION_DURATION_STD_SEC  = 2.0
