package com.frauddetection.common.model;

import com.fasterxml.jackson.annotation.JsonIgnore;
import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonProperty;

import java.io.Serializable;

@JsonIgnoreProperties(ignoreUnknown = true)
public class Transaction implements Serializable {

    @JsonProperty("tx_id")
    public String txId;

    @JsonProperty("simulation_timestamp")
    public String simulationTimestamp;

    @JsonProperty("produced_at")
    public String producedAt;

    @JsonProperty("source_account_id")
    public String sourceAccountId;

    @JsonProperty("target_account_id")
    public String targetAccountId;

    @JsonProperty("amount")
    public long amount;

    @JsonProperty("channel")
    public String channel;

    @JsonProperty("payment_method")
    public String paymentMethod;

    @JsonProperty("location")
    public Location location;

    @JsonProperty("device")
    public Device device;

    @JsonProperty("behavioral_raw")
    public BehavioralRaw behavioralRaw;

    // from the Kafka x-dlq-attempt header, not the payload; carried so a processing-stage DLQ record keeps it
    @JsonIgnore
    public int replayAttempt;

    public Transaction() {}

    public static class Location implements Serializable {

        @JsonProperty("lat")
        public double lat;

        @JsonProperty("lon")
        public double lon;

        @JsonProperty("ip_address")
        public String ipAddress;

        public Location() {}
    }

    public static class Device implements Serializable {

        @JsonProperty("device_id")
        public String deviceId;

        @JsonProperty("os_version")
        public String osVersion;

        @JsonProperty("is_rooted_jailbroken")
        public boolean isRootedJailbroken;

        public Device() {}
    }

    public static class BehavioralRaw implements Serializable {

        @JsonProperty("pin_retry_count")
        public int pinRetryCount;

        @JsonProperty("session_duration_sec")
        public double sessionDurationSec;

        public BehavioralRaw() {}
    }
}
