package com.frauddetection.cep.processor;

import com.frauddetection.cep.patterns.BlacklistedTargetPattern;
import com.frauddetection.cep.patterns.BruteForcePattern;
import com.frauddetection.cep.patterns.CepPattern;
import com.frauddetection.cep.patterns.ImpossibleTravelPattern;
import com.frauddetection.cep.patterns.RapidFanoutPattern;
import com.frauddetection.common.model.DecisionStatus;
import com.frauddetection.common.model.Transaction;
import org.apache.flink.api.common.functions.RuntimeContext;
import org.apache.flink.api.java.utils.ParameterTool;

import java.io.IOException;
import java.io.InputStream;
import java.util.List;
import java.util.Map;
import java.util.Optional;

public class CepEvaluator {

    // every pattern is severe -> BLOCK; checked in this order
    private final List<CepPattern> patterns;

    public CepEvaluator(RuntimeContext ctx) {
        ParameterTool params = loadParams();
        patterns = List.of(
                new BlacklistedTargetPattern(params),
                new ImpossibleTravelPattern(ctx, params),
                new RapidFanoutPattern(ctx, params),
                new BruteForcePattern(ctx, params)
        );
    }

    // Every pattern sees every transaction (so its per-account state stays current); the first match wins.
    public Optional<CepResult> evaluate(Transaction tx) throws Exception {
        CepResult result = null;
        for (CepPattern pattern : patterns) {
            if (pattern.matches(tx) && result == null) {
                result = new CepResult(DecisionStatus.BLOCK, pattern.getName());
            }
        }
        return Optional.ofNullable(result);
    }

    public record CepResult(DecisionStatus status, String patternName) {}

    private static ParameterTool loadParams() {
        try (InputStream is = CepEvaluator.class.getResourceAsStream("/cep-engine.properties")) {
            return is != null ? ParameterTool.fromPropertiesFile(is) : ParameterTool.fromMap(Map.of());
        } catch (IOException e) {
            return ParameterTool.fromMap(Map.of());
        }
    }
}
