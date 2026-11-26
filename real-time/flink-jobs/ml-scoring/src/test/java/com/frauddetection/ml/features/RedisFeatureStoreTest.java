package com.frauddetection.ml.features;

import org.junit.jupiter.api.Test;
import redis.clients.jedis.Jedis;

import java.util.Map;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

class RedisFeatureStoreTest {

    @Test
    void parse_readsTheAccountHash() {
        AccountProfile p = RedisFeatureStore.parse(Map.of(
                "persona", "RETIREE",
                "familiar_account", "ACC_00001,ACC_00002",
                "avg_amount_24h", "422000", "avg_amount_7d", "566000", "avg_amount_30d", "613000"));

        assertEquals("RETIREE", p.persona);
        assertEquals(Set.of("ACC_00001", "ACC_00002"), p.familiarAccounts);
        assertEquals(422_000.0, p.avgAmount24h);
        assertEquals(566_000.0, p.avgAmount7d);
        assertEquals(613_000.0, p.avgAmount30d);
    }

    @Test
    void parse_missingAccountOrFields() {
        assertNull(RedisFeatureStore.parse(Map.of()), "unknown account");

        AccountProfile p = RedisFeatureStore.parse(Map.of("persona", "STUDENT", "familiar_account", "",
                "avg_amount_7d", "oops"));
        assertEquals(Set.of(), p.familiarAccounts);
        assertNull(p.avgAmount24h);
        assertNull(p.avgAmount7d, "unparsable -> missing");
    }

    @Test
    void unreachableRedis_givesNoProfileInsteadOfFailing() {
        RedisFeatureStore store = new RedisFeatureStore();
        store.open("localhost", 1);  // nothing listens there
        assertNull(store.profile("ACC_00000"));
        store.close();
    }

    // against the local stack (infra: redis + redis-init); skipped when it isn't running
    @Test
    void profile_fromTheLoadedRedis() {
        boolean loaded;
        try (Jedis jedis = new Jedis("localhost", 6379)) {
            loaded = jedis.exists(RedisFeatureStore.KEY_PREFIX + "ACC_00000");
        } catch (Exception e) {
            loaded = false;
        }
        assumeTrue(loaded, "no Redis with loaded accounts on localhost:6379");

        RedisFeatureStore store = new RedisFeatureStore();
        store.open("localhost", 6379);
        AccountProfile p = store.profile("ACC_00000");
        assertNotNull(p);
        assertNotNull(p.persona);
        assertNotNull(p.avgAmount30d);
        assertEquals(false, p.familiarAccounts.isEmpty());
        assertNull(store.profile("ACC_99999_NOT_AN_ACCOUNT"));
        store.close();
    }
}
