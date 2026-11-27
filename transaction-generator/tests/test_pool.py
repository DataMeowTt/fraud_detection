"""Account pool: ids, closed familiar blocks, and no clash with the fraud receivers' ids."""
import random

from src.generator.pool import account_id, build_accounts
from src.settings import (
    FAMILIAR_BLOCK, FRD_MERCHANT_ID_START, FRD_MULE_ID_START, MULE_ID_RANGE, N_FRD_MERCHANTS, NUM_ACCOUNTS,
)


def number(acc: str) -> int:
    return int(acc.removeprefix("ACC_"))


def test_ids_keep_five_digits_then_grow():
    assert account_id(0) == "ACC_00000"
    assert account_id(19_999) == "ACC_19999"
    assert account_id(NUM_ACCOUNTS - 1) == "ACC_2999999"


def test_fraud_receivers_are_above_the_pool():
    mules = range(FRD_MULE_ID_START, FRD_MULE_ID_START + MULE_ID_RANGE)
    merchants = range(FRD_MERCHANT_ID_START, FRD_MERCHANT_ID_START + N_FRD_MERCHANTS)
    assert mules.start >= NUM_ACCOUNTS and merchants.start >= NUM_ACCOUNTS
    assert mules.stop <= merchants.start                 # mules and fraud merchants don't overlap either
    assert len(account_id(merchants.stop)) <= len("ACC_") + 7   # still within the schema's ACC_[0-9]{5,7}


def test_familiar_accounts_stay_in_their_block():
    random.seed(1)
    for first in (0, FAMILIAR_BLOCK, NUM_ACCOUNTS - FAMILIAR_BLOCK):
        for account in build_accounts(first, 500):
            i = number(account["account_id"])
            block = i - i % FAMILIAR_BLOCK
            assert account["familiar_account"], "every account has familiar accounts"
            for friend in account["familiar_account"]:
                assert block <= number(friend) < block + FAMILIAR_BLOCK
                assert friend != account["account_id"]


def test_demo_pool_is_closed():
    """The demo uses the first FAMILIAR_BLOCK accounts: none of them transfers to an account outside."""
    random.seed(2)
    demo = build_accounts(0, FAMILIAR_BLOCK)
    ids = {a["account_id"] for a in demo}
    assert all(f in ids for a in demo for f in a["familiar_account"])
