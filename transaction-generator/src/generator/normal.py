import random
from datetime import datetime

from src.generator.pool import Pool
from src.generator.transaction import account_target, build_tx, merchant_target, pick
from src.settings import (
    AMOUNT_MULTIPLIER, AMOUNT_SPREAD, CHANNEL_WEIGHTS, COUNTERPARTY_WEIGHTS, CREDIT_CARD_PROB,
    FAMILIAR_TRANSFER_PROB, MAX_NORMAL_AMOUNT, MCC_TELECOM, MCC_UTILITIES, MIN_AMOUNT, TXN_TYPE_WEIGHTS,
)


def normal_amount(source: dict, txn_type: str) -> int:
    expected = source["avg_amount_7d"] * AMOUNT_MULTIPLIER[txn_type]
    amount = min(MAX_NORMAL_AMOUNT, max(MIN_AMOUNT, expected * random.lognormvariate(0, AMOUNT_SPREAD)))
    step = 50_000 if txn_type == "WITHDRAWAL" else 1_000  # ATMs dispense whole notes
    return max(step, int(round(amount / step)) * step)


def pick_target(source: dict, txn_type: str, counterparty_type: str, pool: Pool) -> dict:
    if counterparty_type == "ME2ME":
        return account_target(source)
    if counterparty_type == "P2M":
        if txn_type == "BILL_PAY":
            merchants = pool.merchants_by_mcc[MCC_UTILITIES]
        elif txn_type == "TOPUP":
            merchants = pool.merchants_by_mcc[MCC_TELECOM]
        else:
            merchants = pool.shop_merchants
        return merchant_target(random.choice(merchants))
    if random.random() < FAMILIAR_TRANSFER_PROB:
        return account_target(pool.by_id[random.choice(source["familiar_account"])])
    return account_target(pool.random_account(exclude=source["account_id"]))


def make_normal_tx(source: dict, pool: Pool, event_dt: datetime) -> dict:
    txn_type = pick(TXN_TYPE_WEIGHTS[source["persona"]])
    counterparty_type = pick(COUNTERPARTY_WEIGHTS[txn_type])
    return build_tx(
        event_dt=event_dt,
        amount=normal_amount(source, txn_type),
        txn_type=txn_type,
        channel=pick(CHANNEL_WEIGHTS[txn_type]),
        source=source,
        card_type="Credit" if txn_type == "PAYMENT" and random.random() < CREDIT_CARD_PROB else "Debit",
        counterparty_type=counterparty_type,
        target=pick_target(source, txn_type, counterparty_type, pool),
    )
