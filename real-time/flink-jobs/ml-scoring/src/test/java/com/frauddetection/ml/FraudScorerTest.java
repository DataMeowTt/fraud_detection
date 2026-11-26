package com.frauddetection.ml;

import com.frauddetection.common.model.DecisionStatus;
import com.frauddetection.ml.features.FeatureExtractor;
import com.frauddetection.ml.scorer.FraudScorer;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

// Runs against the model train_model.ipynb exported (skipped when the file is not there).
class FraudScorerTest {

    private static final Path MODEL = Path.of("../../../ml-training/data/model_detection.json");
    private static FraudScorer scorer;

    @BeforeAll
    static void load() throws Exception {
        assumeTrue(Files.exists(MODEL), "no model at " + MODEL.toAbsolutePath());
        scorer = new FraudScorer();
        scorer.open(Files.readAllBytes(MODEL), null, null);  // also checks the feature names against the model
    }

    private static float[] vector(Object... nameValues) {
        float[] f = new float[FeatureExtractor.NUM_FEATURES];
        List<String> names = List.of(FeatureExtractor.FEATURE_NAMES);
        for (int i = 0; i < nameValues.length; i += 2) {
            f[names.indexOf((String) nameValues[i])] = ((Number) nameValues[i + 1]).floatValue();
        }
        return f;
    }

    @Test
    void thresholds_comeFromTheModelFile() {
        assertTrue(scorer.blockThreshold() > 0 && scorer.blockThreshold() < 1);
        assertEquals(scorer.blockThreshold() - 0.1f, scorer.alertThreshold(), 1e-6f);
    }

    @Test
    void takeoverScoresHigherThanAnOrdinaryTransfer() throws Exception {
        float[] ordinary = vector("hour_of_day", 12, "log_amount_ratio_24h", 0.6, "log_amount_ratio_7d", 0.6,
                "log_amount_ratio_30d", 0.6, "time_since_last_tx_sec", 20_000, "distance_from_last_km", 2,
                "ip_changed", 0, "session_duration", 45, "persona_code", 1, "is_p2p", 1);
        float[] takeover = vector("hour_of_day", 3, "log_amount_ratio_24h", 3.2, "log_amount_ratio_7d", 3.2,
                "log_amount_ratio_30d", 3.2, "time_since_last_tx_sec", 30_000, "distance_from_last_km", 2,
                "ip_changed", 1, "is_new_target", 1, "session_duration", 45,
                "persona_code", 3, "is_p2p", 1, "new_target_ratio", 3.2);

        float[] scores = scorer.scoreBatch(new float[][]{ordinary, takeover});
        System.out.println("scores ordinary / takeover = " + Arrays.toString(scores));

        assertTrue(scores[0] < scores[1]);
        assertEquals(DecisionStatus.APPROVED, scorer.decide(scores[0]));
        assertEquals(DecisionStatus.BLOCK, scorer.decide(scores[1]));
    }

    @Test
    void decide_blocksAtThresholdAndAlertsJustUnder() {
        float block = scorer.blockThreshold();
        assertEquals(DecisionStatus.BLOCK, scorer.decide(block));
        assertEquals(DecisionStatus.ALERT, scorer.decide(block - 0.05f));
        assertEquals(DecisionStatus.APPROVED, scorer.decide(block - 0.2f));
    }
}
