package com.kafkacamel.service;

import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.Optional;

import org.springframework.stereotype.Service;

import com.google.cloud.kms.v1.DecryptRequest;
import com.google.cloud.kms.v1.DecryptResponse;
import com.google.cloud.kms.v1.KeyManagementServiceClient;

import lombok.extern.slf4j.Slf4j;

@Service
@Slf4j
public class KmsCryptoService {

    public Optional<String> decryptBase64(String keyResourceName, String ciphertextBase64) {
        if (keyResourceName == null || keyResourceName.isBlank()) {
            return Optional.empty();
        }
        if (ciphertextBase64 == null || ciphertextBase64.isBlank()) {
            return Optional.empty();
        }

        try (KeyManagementServiceClient client = KeyManagementServiceClient.create()) {
            byte[] ciphertext = Base64.getDecoder().decode(ciphertextBase64);
            DecryptRequest request = DecryptRequest.newBuilder()
                .setName(keyResourceName)
                .setCiphertext(com.google.protobuf.ByteString.copyFrom(ciphertext))
                .build();
            DecryptResponse response = client.decrypt(request);
            return Optional.of(response.getPlaintext().toString(StandardCharsets.UTF_8));
        } catch (Exception e) {
            log.warn("Unable to decrypt payload with KMS key {}: {}", keyResourceName, e.getMessage());
            return Optional.empty();
        }
    }
}
