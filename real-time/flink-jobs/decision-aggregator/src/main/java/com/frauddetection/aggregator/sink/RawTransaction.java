package com.frauddetection.aggregator.sink;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.frauddetection.common.model.Transaction;
import org.apache.flink.api.common.serialization.AbstractDeserializationSchema;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * A message of the raw-transactions topic: the transaction exactly as sent to "transactions" plus its
 * ground-truth label. Written by the generator for the audit table fraud.raw_transactions only; never fed to
 * the detection pipeline.
 */
@JsonIgnoreProperties(ignoreUnknown = true)
public class RawTransaction extends Transaction {

    @JsonProperty("is_fraud")
    public boolean isFraud;

    @JsonProperty("fraud_pattern")
    public String fraudPattern;

    public RawTransaction() {}

    /** Unreadable messages are logged and skipped (returning null drops them). */
    public static class Deserializer extends AbstractDeserializationSchema<RawTransaction> {

        private static final Logger LOG = LoggerFactory.getLogger(Deserializer.class);
        private static final ObjectMapper MAPPER = new ObjectMapper();

        @Override
        public RawTransaction deserialize(byte[] message) {
            try {
                RawTransaction tx = MAPPER.readValue(message, RawTransaction.class);
                if (tx.txId == null || tx.eventTimestamp == null || tx.producedAt == null) {
                    LOG.warn("raw-transactions: skipped a message without tx_id / timestamps");
                    return null;
                }
                return tx;
            } catch (Exception e) {
                LOG.warn("raw-transactions: skipped an unreadable message: {}", e.getMessage());
                return null;
            }
        }
    }
}
