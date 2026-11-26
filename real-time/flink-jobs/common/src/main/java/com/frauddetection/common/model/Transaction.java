package com.frauddetection.common.model;

import com.fasterxml.jackson.annotation.JsonIgnore;
import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonProperty;

import java.io.Serializable;

@JsonIgnoreProperties(ignoreUnknown = true)
public class Transaction implements Serializable {

    // Kafka header set by the generator on warmup traffic: decided as usual, never written to ClickHouse
    public static final String WARMUP_HEADER = "x-warmup";

    @JsonProperty("tx_id")
    public String txId;

    @JsonProperty("event_timestamp")
    public String eventTimestamp;

    @JsonProperty("produced_at")
    public String producedAt;

    @JsonProperty("amount")
    public long amount;

    @JsonProperty("txn_type")
    public String txnType;

    @JsonProperty("channel")
    public String channel;

    @JsonProperty("source_account")
    public SourceAccount sourceAccount;

    @JsonProperty("counterparty_type")
    public String counterpartyType;

    @JsonProperty("target_account")
    public TargetAccount targetAccount;

    @JsonProperty("is_new_device")
    public boolean isNewDevice;

    @JsonProperty("is_jailbroken")
    public boolean isJailbroken;

    @JsonProperty("gps_lat")
    public double gpsLat;

    @JsonProperty("gps_lon")
    public double gpsLon;

    @JsonProperty("ip_prefix")
    public String ipPrefix;

    @JsonProperty("behavior")
    public Behavior behavior;

    // from the Kafka x-dlq-attempt header, not the payload; carried so a processing-stage DLQ record keeps it
    @JsonIgnore
    public int replayAttempt;

    // from the Kafka x-warmup header, not the payload
    @JsonIgnore
    public boolean warmup;

    // the Kafka record timestamp, not the payload: the broker's append time (the topic uses LogAppendTime)
    @JsonIgnore
    public String kafkaAt;

    public Transaction() {}

    @JsonIgnore
    public String sourceAccountId() {
        return sourceAccount == null ? null : sourceAccount.sourceAccountId;
    }

    @JsonIgnore
    public String targetAccountId() {
        return targetAccount == null ? null : targetAccount.targetAccountId;
    }

    public static class SourceAccount implements Serializable {

        @JsonProperty("source_account_id")
        public String sourceAccountId;

        @JsonProperty("card_type")
        public String cardType;

        public SourceAccount() {}
    }

    public static class TargetAccount implements Serializable {

        @JsonProperty("target_account_id")
        public String targetAccountId;

        @JsonProperty("merchant_id")
        public String merchantId;

        @JsonProperty("mcc")
        public String mcc;

        public TargetAccount() {}
    }

    public static class Behavior implements Serializable {

        @JsonProperty("session_duration")
        public double sessionDuration;

        @JsonProperty("failed_login_count")
        public int failedLoginCount;

        @JsonProperty("failed_pin_count")
        public int failedPinCount;

        public Behavior() {}
    }
}
