package com.frauddetection.ml.scorer;

import com.frauddetection.common.model.DecisionStatus;
import com.frauddetection.ml.features.FeatureExtractor;
import com.frauddetection.ml.loader.ModelLoader;
import ml.dmlc.xgboost4j.java.Booster;
import ml.dmlc.xgboost4j.java.DMatrix;
import ml.dmlc.xgboost4j.java.XGBoost;

import java.io.Serializable;
import java.util.Arrays;

/**
 * Scores feature vectors with the XGBoost model from MinIO and turns a score into a decision:
 * <pre>
 *   score >= blockThreshold                 -> BLOCK
 *   blockThreshold - alertMargin <= score   -> ALERT    (just under the threshold)
 *   otherwise                               -> APPROVED
 * </pre>
 * blockThreshold is the "threshold" attribute train_model.ipynb stores in the model file (ML_BLOCK_THRESHOLD
 * overrides it); alertMargin is ML_ALERT_MARGIN (default 0.1).
 */
public class FraudScorer implements Serializable {

    private static final int NUM_FEATURES = FeatureExtractor.NUM_FEATURES;
    private static final float DEFAULT_ALERT_MARGIN = 0.1f;

    private float blockThreshold;
    private float alertThreshold;
    private transient Booster booster;

    public void open() throws Exception {
        String endpoint  = System.getenv().getOrDefault("MINIO_ENDPOINT",   "http://minio:9000");
        String accessKey = System.getenv().getOrDefault("MINIO_ACCESS_KEY", "minioadmin");
        String secretKey = System.getenv().getOrDefault("MINIO_SECRET_KEY", "minioadmin123");
        String bucket    = System.getenv().getOrDefault("MINIO_BUCKET",     "ml-models");
        String modelKey  = System.getenv().getOrDefault("MINIO_MODEL_KEY",  "model_detection.json");
        int nthread      = Integer.parseInt(System.getenv().getOrDefault("ML_SCORER_NTHREAD", "2"));

        open(ModelLoader.load(endpoint, accessKey, secretKey, bucket, modelKey),
             System.getenv("ML_BLOCK_THRESHOLD"), System.getenv("ML_ALERT_MARGIN"));
        booster.setParam("nthread", nthread);
    }

    /** blockThresholdOverride / alertMargin: null = from the model file / the default margin. */
    public void open(byte[] modelBytes, String blockThresholdOverride, String alertMargin) throws Exception {
        booster = XGBoost.loadModel(modelBytes);

        String[] modelFeatures = booster.getFeatureNames();
        if (modelFeatures != null && modelFeatures.length > 0
                && !Arrays.equals(modelFeatures, FeatureExtractor.FEATURE_NAMES)) {
            throw new IllegalStateException("model features " + Arrays.toString(modelFeatures)
                    + " != FeatureExtractor.FEATURE_NAMES " + Arrays.toString(FeatureExtractor.FEATURE_NAMES));
        }

        String threshold = blockThresholdOverride != null ? blockThresholdOverride : booster.getAttr("threshold");
        if (threshold == null) {
            throw new IllegalStateException("no threshold: the model has no 'threshold' attribute and "
                    + "ML_BLOCK_THRESHOLD is not set");
        }
        blockThreshold = Float.parseFloat(threshold);
        alertThreshold = blockThreshold - (alertMargin != null ? Float.parseFloat(alertMargin) : DEFAULT_ALERT_MARGIN);
    }

    public float[] scoreBatch(float[][] featuresBatch) throws Exception {
        int batchSize = featuresBatch.length;
        float[] flat = new float[batchSize * NUM_FEATURES];
        for (int i = 0; i < batchSize; i++) {
            System.arraycopy(featuresBatch[i], 0, flat, i * NUM_FEATURES, NUM_FEATURES);
        }

        DMatrix matrix = new DMatrix(flat, batchSize, NUM_FEATURES, Float.NaN);
        try {
            float[][] predictions = booster.predict(matrix);
            float[] scores = new float[batchSize];
            for (int i = 0; i < batchSize; i++) {
                scores[i] = predictions[i][0];
            }
            return scores;
        } finally {
            matrix.dispose();
        }
    }

    public DecisionStatus decide(float score) {
        if (score >= blockThreshold) {
            return DecisionStatus.BLOCK;
        }
        return score >= alertThreshold ? DecisionStatus.ALERT : DecisionStatus.APPROVED;
    }

    public float blockThreshold() {
        return blockThreshold;
    }

    public float alertThreshold() {
        return alertThreshold;
    }
}
