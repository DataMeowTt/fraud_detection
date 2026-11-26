package com.frauddetection.cep.patterns;

import com.frauddetection.common.model.Transaction;
import org.apache.flink.api.java.utils.ParameterTool;

/**
 * BLOCK: the receiver is a known mule account. Blacklisted accounts carry the BL_ACC_ prefix,
 * so no lookup table is needed.
 */
public class BlacklistedTargetPattern implements CepPattern {

    private final String prefix;

    public BlacklistedTargetPattern(ParameterTool params) {
        this.prefix = params.get("cep.blacklisted-target.prefix", "BL_ACC_");
    }

    @Override
    public String getName() {
        return "BLACKLISTED_TARGET";
    }

    @Override
    public boolean matches(Transaction tx) {
        String target = tx.targetAccountId();
        return target != null && target.startsWith(prefix);
    }
}
