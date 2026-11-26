import math
import random
from dataclasses import dataclass
from datetime import datetime, timedelta

from src.settings import (
    BIG_PURCHASE_RATE, BIG_PURCHASE_RATIO, BIG_PURCHASE_TYPES, BRUTE_FORCE_MIN_FAILS, CITY_COORDS, IP_PREFIX_POOL,
    ML_FRAUD_MAX_AMOUNT, PIN_FAIL_RATE, TRAVEL_DAYS, TRAVEL_SPEED_KMH, TRAVEL_START_PROB, TX_LOCATION_JITTER_DEG,
)

EARTH_RADIUS_KM = 6371.0


def distance_km(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    d_lat, d_lon = math.radians(lat2 - lat1), math.radians(lon2 - lon1)
    a = math.sin(d_lat / 2) ** 2 + math.cos(math.radians(lat1)) * math.cos(math.radians(lat2)) * math.sin(d_lon / 2) ** 2
    return 2 * EARTH_RADIUS_KM * math.asin(math.sqrt(a))


@dataclass
class Trip:
    leave: datetime    # leaves home; on the way until `arrive`
    arrive: datetime
    back: datetime     # leaves the other city; on the way home until `home`
    home: datetime
    lat: float
    lon: float
    ip_prefix: str


# Legit but unusual normal traffic, so no single signal separates the ML fraud (the training data has the same):
#   TRAVEL        1-3 day business trip: GPS in another city + another IP prefix. No tx while on the way, so the
#                 jump stays under the IMPOSSIBLE_TRAVEL speed.
#   PIN_FAIL      the owner types a wrong PIN 3 times first.
#   BIG_PURCHASE  car, tuition, deposit: an amount in the same range as the ML fraud.
# The noise kind goes into tx["noise"] (a label: not sent to Kafka).
class Noise:
    def __init__(self) -> None:
        self.trips: dict[str, Trip] = {}

    # called once per simulated day: drops finished trips, then some accounts leave during the day
    def plan_day(self, day_start: datetime, accounts: list[dict]) -> None:
        self.trips = {k: t for k, t in self.trips.items() if t.home > day_start}
        for account in accounts:
            if account["account_id"] in self.trips or random.random() >= TRAVEL_START_PROB:
                continue
            home_city = min(CITY_COORDS.values(),
                            key=lambda c: (c[0] - account["home_lat"]) ** 2 + (c[1] - account["home_lon"]) ** 2)
            lat, lon = random.choice([c for c in CITY_COORDS.values() if c != home_city])
            transit = timedelta(hours=distance_km(account["home_lat"], account["home_lon"], lat, lon) / TRAVEL_SPEED_KMH)
            leave = day_start + random.random() * timedelta(days=1)
            arrive = leave + transit
            back = arrive + timedelta(days=random.uniform(*TRAVEL_DAYS))
            ip = random.choice([p for p in IP_PREFIX_POOL if p != account["home_ip_prefix"]])
            self.trips[account["account_id"]] = Trip(leave, arrive, back, back + transit, lat, lon, ip)

    # on the way to / back from a trip: the account makes no transaction
    def in_transit(self, account_id: str, at: datetime) -> bool:
        trip = self.trips.get(account_id)
        return trip is not None and (trip.leave <= at < trip.arrive or trip.back <= at < trip.home)

    # any part of a trip overlaps [start, end]: fraud skips these victims (a home-located fraud tx next to a
    # far-away trip tx would look like impossible travel)
    def away(self, account_id: str, start: datetime, end: datetime) -> bool:
        trip = self.trips.get(account_id)
        return trip is not None and trip.leave <= end and start < trip.home

    def apply(self, tx: dict, account: dict, at: datetime) -> dict:
        kinds = []
        trip = self.trips.get(account["account_id"])
        if trip is not None and trip.arrive <= at < trip.back:
            tx["gps_lat"] = round(trip.lat + random.uniform(-TX_LOCATION_JITTER_DEG, TX_LOCATION_JITTER_DEG), 6)
            tx["gps_lon"] = round(trip.lon + random.uniform(-TX_LOCATION_JITTER_DEG, TX_LOCATION_JITTER_DEG), 6)
            tx["ip_prefix"] = trip.ip_prefix
            kinds.append("TRAVEL")
        if random.random() < PIN_FAIL_RATE:
            tx["behavior"]["failed_pin_count"] = BRUTE_FORCE_MIN_FAILS
            kinds.append("PIN_FAIL")
        if tx["txn_type"] in BIG_PURCHASE_TYPES and random.random() < BIG_PURCHASE_RATE:
            tx["amount"] = min(ML_FRAUD_MAX_AMOUNT,
                               round(account["avg_amount_30d"] * random.uniform(*BIG_PURCHASE_RATIO), -3))
            kinds.append("BIG_PURCHASE")
        tx["noise"] = "|".join(kinds) or "NONE"
        return tx
