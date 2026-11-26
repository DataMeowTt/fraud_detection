package com.frauddetection.ml.loader;

import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.GetObjectRequest;

/**
 * Downloads the model file from S3. Region (AWS_REGION) and credentials (the instance role) come from the
 * AWS SDK default provider chains: no endpoint, no access key.
 */
public class ModelLoader {

    public static byte[] load(String bucket, String key) {
        try (S3Client s3 = S3Client.create()) {
            return s3.getObjectAsBytes(GetObjectRequest.builder().bucket(bucket).key(key).build()).asByteArray();
        }
    }
}
