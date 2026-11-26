package com.frauddetection.rules;

import com.frauddetection.common.model.DecisionStatus;
import com.frauddetection.common.model.FraudDecision;
import com.frauddetection.common.model.FraudRule;
import com.frauddetection.common.model.Transaction;
import com.frauddetection.rules.processor.RuleEvaluator;
import org.junit.jupiter.api.Test;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Optional;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class RuleEvaluatorTest {

    private static FraudRule rule(String id, String field, String op, double threshold, String value, String action) {
        FraudRule rule = new FraudRule();
        rule.ruleId = id;
        rule.field = field;
        rule.operator = op;
        rule.threshold = threshold;
        rule.value = value;
        rule.action = action;
        rule.enabled = true;
        return rule;
    }

    // same rule set the transaction generator publishes at startup
    private static Map<String, FraudRule> defaultRules() {
        Map<String, FraudRule> rules = new LinkedHashMap<>();
        rules.put("SHORT_SESSION", rule("SHORT_SESSION", "behavior.session_duration", "LT", 7, null, "ALERT"));
        rules.put("NEW_DEVICE", rule("NEW_DEVICE", "is_new_device", "EQ", 0, "true", "ALERT"));
        rules.put("HIGH_AMOUNT_SINGLE", rule("HIGH_AMOUNT_SINGLE", "amount", "GT", 1_000_000_000, null, "BLOCK"));
        rules.put("JAILBROKEN_DEVICE", rule("JAILBROKEN_DEVICE", "is_jailbroken", "EQ", 0, "true", "BLOCK"));
        return rules;
    }

    private static Transaction tx() {
        Transaction tx = new Transaction();
        tx.txId = "tx_1";
        tx.eventTimestamp = "2026-01-01T00:00:00.000Z";
        tx.producedAt = "2026-01-01T00:00:00.000000Z";
        tx.amount = 500_000L;
        tx.txnType = "TRANSFER";
        tx.channel = "MOBILE";
        tx.counterpartyType = "P2P";
        tx.sourceAccount = new Transaction.SourceAccount();
        tx.sourceAccount.sourceAccountId = "ACC_00001";
        tx.sourceAccount.cardType = "Debit";
        tx.targetAccount = new Transaction.TargetAccount();
        tx.targetAccount.targetAccountId = "ACC_00002";
        tx.behavior = new Transaction.Behavior();
        tx.behavior.sessionDuration = 40.0;
        return tx;
    }

    private static Optional<FraudDecision> evaluate(Transaction tx) {
        return new RuleEvaluator().evaluate(tx, defaultRules().entrySet());
    }

    @Test
    void normalTransaction_hitsNoRule() {
        assertFalse(evaluate(tx()).isPresent());
    }

    @Test
    void highAmount_blocks() {
        Transaction tx = tx();
        tx.amount = 1_500_000_000L;
        assertEquals("HIGH_AMOUNT_SINGLE", evaluate(tx).get().ruleName);
        assertEquals(DecisionStatus.BLOCK, evaluate(tx).get().status);
    }

    @Test
    void amountAtThreshold_isNotBlocked() {
        Transaction tx = tx();
        tx.amount = 1_000_000_000L;
        assertFalse(evaluate(tx).isPresent());
    }

    @Test
    void jailbrokenDevice_blocks() {
        Transaction tx = tx();
        tx.isJailbroken = true;
        assertEquals(DecisionStatus.BLOCK, evaluate(tx).get().status);
        assertEquals("JAILBROKEN_DEVICE", evaluate(tx).get().ruleName);
    }

    @Test
    void shortSession_alerts() {
        Transaction tx = tx();
        tx.behavior.sessionDuration = 6.9;
        assertEquals(DecisionStatus.ALERT, evaluate(tx).get().status);
        assertEquals("SHORT_SESSION", evaluate(tx).get().ruleName);
    }

    @Test
    void sessionOfExactlySevenSeconds_isNotShort() {
        Transaction tx = tx();
        tx.behavior.sessionDuration = 7.0;
        assertFalse(evaluate(tx).isPresent());
    }

    @Test
    void newDevice_alerts() {
        Transaction tx = tx();
        tx.isNewDevice = true;
        assertEquals(DecisionStatus.ALERT, evaluate(tx).get().status);
        assertEquals("NEW_DEVICE", evaluate(tx).get().ruleName);
    }

    @Test
    void blockRuleWinsOverAlertRule_evenWhenTheAlertComesFirst() {
        Transaction tx = tx();
        tx.isNewDevice = true;
        tx.isJailbroken = true;
        Optional<FraudDecision> decision = evaluate(tx);
        assertTrue(decision.isPresent());
        assertEquals(DecisionStatus.BLOCK, decision.get().status);
        assertEquals("JAILBROKEN_DEVICE", decision.get().ruleName);
    }

    @Test
    void nestedTextField_matchesWithEq() {
        Transaction tx = tx();
        Map<String, FraudRule> rules = Map.of("SRC", rule("SRC", "source_account.source_account_id", "EQ", 0, "ACC_00001", "BLOCK"));
        assertEquals("SRC", new RuleEvaluator().evaluate(tx, rules.entrySet()).get().ruleName);
    }

    @Test
    void disabledRule_isIgnored() {
        Transaction tx = tx();
        tx.isJailbroken = true;
        FraudRule disabled = rule("JAILBROKEN_DEVICE", "is_jailbroken", "EQ", 0, "true", "BLOCK");
        disabled.enabled = false;
        assertFalse(new RuleEvaluator().evaluate(tx, Map.of("J", disabled).entrySet()).isPresent());
    }
}
