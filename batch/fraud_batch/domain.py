"""Facts about the generator and the Flink job that the batch layer needs (kept in sync by hand)."""

# transaction-generator/src/settings.py CITY_COORDS
CITY_COORDS = {
    "Hanoi": (21.0285, 105.8542),
    "HCM City": (10.7626, 106.6602),
    "Da Nang": (16.0544, 108.2022),
    "Can Tho": (10.0452, 105.7469),
    "Hai Phong": (20.8449, 106.6881),
}

# transaction-generator/src/settings.py MCC_*
MCC_GROUP = {
    "5411": "Grocery", "5812": "Restaurant", "5999": "Retail", "5541": "Fuel",
    "4814": "Telecom", "4900": "Utilities", "7995": "Gambling", "5944": "Jewelry",
}

# Layer each generator scenario is designed to be caught by (Flink rule names / CEP pattern names / ML)
INTENDED_LAYER = {
    "HIGH_AMOUNT_SINGLE": "RULE", "JAILBROKEN_DEVICE": "RULE", "SHORT_SESSION": "RULE", "NEW_DEVICE": "RULE",
    "BLACKLISTED_TARGET": "CEP", "IMPOSSIBLE_TRAVEL": "CEP", "RAPID_FANOUT": "CEP", "BRUTE_FORCE": "CEP",
    "SOFT_TAKEOVER": "ML", "SCAM_TRANSFER": "ML", "CARD_TAKEOVER": "ML", "NEAR_BRUTE_FORCE": "ML",
    "SLOW_DRAIN": "ML",
}

# FeatureExtractor.FEATURE_NAMES (same order as enriched_transactions)
FEATURES = [
    "tx_count_1h", "tx_count_3h", "hour_of_day",
    "is_credit", "is_gambling",
    "log_amount_ratio_24h", "log_amount_ratio_7d", "log_amount_ratio_30d",
    "time_since_last_tx_sec", "distance_from_last_km", "ip_changed",
    "is_new_target", "same_target_count_1h", "target_receiving_3h",
    "session_duration", "failed_pin_count", "failed_login_count",
    "persona_code", "is_p2p", "is_jewelry",
    "retiree_merchant_ratio", "risky_merchant_ratio", "new_target_ratio", "credit_spend_ratio_3h",
]
