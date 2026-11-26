package com.frauddetection.aggregator.pipeline;

import com.frauddetection.common.model.Transaction;

import java.io.Serializable;

/**
 * Envelope around one copy of a transaction: the stream is keyed by {@link #key}, a string built from the key type
 * and the account it groups by. The prefix keeps an account's state as sender apart from its state as receiver.
 */
public class KeyedTx implements Serializable {

    public enum KeyType {
        SOURCE("S|"),  // by sender: Rules, CEP, sender ML features (needs per-account arrival order)
        TARGET("T|");  // by receiver: target_receiving_3h

        final String prefix;

        KeyType(String prefix) {
            this.prefix = prefix;
        }
    }

    public KeyType keyType;
    public String key;
    public Transaction tx;

    public KeyedTx() {}

    public KeyedTx(KeyType keyType, String accountId, Transaction tx) {
        this.keyType = keyType;
        this.key = keyType.prefix + accountId;
        this.tx = tx;
    }
}
