package com.kafkacamel.service;

import java.util.Optional;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import com.google.cloud.secretmanager.v1.AccessSecretVersionRequest;
import com.google.cloud.secretmanager.v1.AccessSecretVersionResponse;
import com.google.cloud.secretmanager.v1.SecretManagerServiceClient;

import lombok.extern.slf4j.Slf4j;

@Service
@Slf4j
public class SecretManagerService {

    @Value("${gcp.project-id:}")
    private String projectId;

    public Optional<String> readSecret(String secretIdOrResource) {
        if (secretIdOrResource == null || secretIdOrResource.isBlank()) {
            return Optional.empty();
        }

        String resourceName = buildResourceName(secretIdOrResource);
        if (resourceName == null) {
            return Optional.empty();
        }

        try (SecretManagerServiceClient client = SecretManagerServiceClient.create()) {
            AccessSecretVersionRequest request = AccessSecretVersionRequest.newBuilder()
                .setName(resourceName)
                .build();
            AccessSecretVersionResponse response = client.accessSecretVersion(request);
            String value = response.getPayload().getData().toStringUtf8();
            return Optional.ofNullable(value);
        } catch (Exception e) {
            log.warn("Unable to read secret from Secret Manager resource={}: {}", resourceName, e.getMessage());
            return Optional.empty();
        }
    }

    private String buildResourceName(String secretIdOrResource) {
        if (secretIdOrResource.startsWith("projects/")) {
            return secretIdOrResource;
        }

        if (projectId == null || projectId.isBlank()) {
            log.warn("GCP project-id is empty; cannot resolve secret id {}", secretIdOrResource);
            return null;
        }

        return String.format("projects/%s/secrets/%s/versions/latest", projectId, secretIdOrResource);
    }
}
