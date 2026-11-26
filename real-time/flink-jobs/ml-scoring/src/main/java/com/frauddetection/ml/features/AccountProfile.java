package com.frauddetection.ml.features;

import java.io.Serializable;
import java.util.Set;

/**
 * Per-account features that are not in the transaction and not in Flink state: they come from the account pool
 * (fraud_detection.accounts / ml-training/data/account_pool.csv) through Redis. Any field may be null (unknown):
 * the features built from it are then sent to the model as missing (NaN).
 */
public class AccountProfile implements Serializable {

    public String persona;                // STUDENT / EMPLOYEE / MERCHANT / RETIREE
    public Set<String> familiarAccounts;  // receivers the account transfers to regularly
    public Double avgAmount24h;           // feature store, refreshed at the end of each day
    public Double avgAmount7d;
    public Double avgAmount30d;

    public AccountProfile() {}

    public AccountProfile(String persona, Set<String> familiarAccounts,
                          Double avgAmount24h, Double avgAmount7d, Double avgAmount30d) {
        this.persona          = persona;
        this.familiarAccounts = familiarAccounts;
        this.avgAmount24h     = avgAmount24h;
        this.avgAmount7d      = avgAmount7d;
        this.avgAmount30d     = avgAmount30d;
    }
}
