package com.frauddetection.rules.processor;

import com.frauddetection.common.model.DecisionStatus;
import com.frauddetection.common.model.FraudDecision;
import com.frauddetection.common.model.FraudRule;
import com.frauddetection.common.model.Transaction;

import java.io.Serializable;
import java.util.Map;
import java.util.Optional;

public class RuleEvaluator implements Serializable {

    // A BLOCK rule wins over an ALERT rule, whatever order the broadcast state returns them in.
    public Optional<FraudDecision> evaluate(Transaction tx, Iterable<Map.Entry<String, FraudRule>> rules) {
        FraudRule alert = null;
        for (Map.Entry<String, FraudRule> entry : rules) {
            FraudRule rule = entry.getValue();
            if (!rule.enabled || !matches(rule, tx)) {
                continue;
            }
            if ("BLOCK".equals(rule.action)) {
                return Optional.of(new FraudDecision(tx, DecisionStatus.BLOCK, rule.ruleId));
            }
            if (alert == null) {
                alert = rule;
            }
        }
        return alert == null ? Optional.empty() : Optional.of(new FraudDecision(tx, DecisionStatus.ALERT, alert.ruleId));
    }

    static boolean matches(FraudRule rule, Transaction tx) {
        Object actual = fieldValue(tx, rule.field);
        if (actual instanceof Number number) {
            return compareNumeric(number.doubleValue(), rule.operator, rule.threshold);
        }
        if (actual != null) {
            return compareText(actual.toString(), rule.operator, rule.value);
        }
        return false;
    }

    // Field names are dot paths into the JSON payload (see schemas/rule-schema.json).
    static Object fieldValue(Transaction tx, String field) {
        if (field == null) {
            return null;
        }
        Transaction.SourceAccount source = tx.sourceAccount;
        Transaction.TargetAccount target = tx.targetAccount;
        Transaction.Behavior behavior = tx.behavior;
        return switch (field) {
            case "amount"            -> tx.amount;
            case "txn_type"          -> tx.txnType;
            case "channel"           -> tx.channel;
            case "counterparty_type" -> tx.counterpartyType;
            case "is_new_device"     -> tx.isNewDevice;
            case "is_jailbroken"     -> tx.isJailbroken;
            case "ip_prefix"         -> tx.ipPrefix;
            case "source_account.source_account_id"      -> source == null ? null : source.sourceAccountId;
            case "source_account.card_type"              -> source == null ? null : source.cardType;
            case "target_account.target_account_id"      -> target == null ? null : target.targetAccountId;
            case "target_account.merchant_id"            -> target == null ? null : target.merchantId;
            case "target_account.mcc"                    -> target == null ? null : target.mcc;
            case "behavior.session_duration"   -> behavior == null ? null : behavior.sessionDuration;
            case "behavior.failed_login_count" -> behavior == null ? null : behavior.failedLoginCount;
            case "behavior.failed_pin_count"   -> behavior == null ? null : behavior.failedPinCount;
            default -> null;
        };
    }

    private static boolean compareNumeric(double actual, String op, double threshold) {
        if (op == null) {
            return false;
        }
        return switch (op) {
            case "GT"  -> actual >  threshold;
            case "GTE" -> actual >= threshold;
            case "LT"  -> actual <  threshold;
            case "LTE" -> actual <= threshold;
            case "EQ"  -> actual == threshold;
            case "NEQ" -> actual != threshold;
            default    -> false;
        };
    }

    // text and boolean fields ("true"/"false"); only EQ / NEQ make sense here
    private static boolean compareText(String actual, String op, String value) {
        if (value == null || op == null) {
            return false;
        }
        return switch (op) {
            case "EQ"  -> actual.equalsIgnoreCase(value);
            case "NEQ" -> !actual.equalsIgnoreCase(value);
            default    -> false;
        };
    }
}
