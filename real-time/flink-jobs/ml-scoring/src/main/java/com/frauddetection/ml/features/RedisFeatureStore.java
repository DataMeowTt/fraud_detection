package com.frauddetection.ml.features;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import redis.clients.jedis.DefaultJedisClientConfig;
import redis.clients.jedis.HostAndPort;
import redis.clients.jedis.JedisPooled;
import redis.clients.jedis.exceptions.JedisException;

import java.io.Serializable;
import java.util.Arrays;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

/**
 * Features the ML layer reads from Redis instead of computing them: {@link #profile}, the account pool row of the
 * source account, loaded from s3://$S3_BUCKET/seed/accounts.parquet by infra/redis/scripts/load-accounts.sh:
 * <pre>
 *   account:&lt;account_id&gt;  hash  persona, familiar_account (comma-separated ids), avg_amount_24h / 7d / 30d
 * </pre>
 * (target_receiving_3h is computed in Flink state by {@link ReceivingWindow}.)
 * A missing account or an unreachable Redis gives null: those features reach the model as missing (NaN) and the
 * transaction is still scored, so Redis being down degrades ML instead of stopping the job.
 */
public class RedisFeatureStore implements Serializable {

    public static final String KEY_PREFIX = "account:";
    private static final Logger LOG = LoggerFactory.getLogger(RedisFeatureStore.class);
    private static final int TIMEOUT_MS = 500;
    private static final long ERROR_LOG_INTERVAL_MS = 60_000;

    private transient JedisPooled redis;
    private transient long lastErrorLogMs;

    public void open() {
        open(System.getenv().getOrDefault("REDIS_HOST", "redis"),
             Integer.parseInt(System.getenv().getOrDefault("REDIS_PORT", "6379")));
    }

    public void open(String host, int port) {
        redis = new JedisPooled(new HostAndPort(host, port), DefaultJedisClientConfig.builder()
                .connectionTimeoutMillis(TIMEOUT_MS)
                .socketTimeoutMillis(TIMEOUT_MS)
                .build());
    }

    public AccountProfile profile(String accountId) {
        if (accountId == null) {
            return null;
        }
        try {
            return parse(redis.hgetAll(KEY_PREFIX + accountId));
        } catch (JedisException e) {
            long now = System.currentTimeMillis();
            if (now - lastErrorLogMs >= ERROR_LOG_INTERVAL_MS) {
                lastErrorLogMs = now;
                LOG.warn("Redis lookup failed, scoring without the account profile (logged once a minute)", e);
            }
            return null;
        }
    }

    /** The profile from the account's hash; null if the account is not in Redis. */
    static AccountProfile parse(Map<String, String> hash) {
        if (hash == null || hash.isEmpty()) {
            return null;
        }
        String familiar = hash.get("familiar_account");
        Set<String> familiarAccounts = familiar == null ? null
                : Arrays.stream(familiar.split(",")).filter(s -> !s.isEmpty()).collect(Collectors.toSet());
        return new AccountProfile(hash.get("persona"), familiarAccounts,
                number(hash.get("avg_amount_24h")), number(hash.get("avg_amount_7d")), number(hash.get("avg_amount_30d")));
    }

    private static Double number(String value) {
        if (value == null || value.isEmpty()) {
            return null;
        }
        try {
            return Double.parseDouble(value);
        } catch (NumberFormatException e) {
            return null;
        }
    }

    public void close() {
        if (redis != null) {
            redis.close();
        }
    }
}
