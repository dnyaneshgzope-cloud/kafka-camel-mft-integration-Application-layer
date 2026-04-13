package com.kafkacamel.service;

import java.io.FileInputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.HashMap;
import java.util.Map;

import jakarta.annotation.PostConstruct;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import com.google.auth.oauth2.GoogleCredentials;
import com.google.cloud.storage.Blob;
import com.google.cloud.storage.BlobId;
import com.google.cloud.storage.BlobInfo;
import com.google.cloud.storage.Storage;
import com.google.cloud.storage.StorageOptions;

import lombok.extern.slf4j.Slf4j;

@Service
@Slf4j
public class GcsStorageService {

    private static final String STORAGE_TYPE_GCS = "GCS";
    private static final String STORAGE_TYPE_LOCAL = "LOCAL";

    private final Storage storage;

    @Value("${gcp.storage.bucket:}")
    private String bucket;

    @Value("${gcp.storage.prefix:messages}")
    private String prefix;

    @Value("${app.runtime-mode:local}")
    private String runtimeMode;

    @Value("${app.local-storage.directory:${java.io.tmpdir}/camel-file-store}")
    private String localStorageDirectory;

    /** Cached after {@link #init()} — avoids repeated string comparisons on hot paths. */
    private boolean cloudMode;

    @PostConstruct
    private void init() {
        this.cloudMode = "cloud".equalsIgnoreCase(runtimeMode) || "gcp".equalsIgnoreCase(runtimeMode);
        log.info("GcsStorageService initialized: cloudMode={}, bucket={}", cloudMode, bucket);
    }

    public GcsStorageService() {
        Storage resolvedStorage;
        try {
            String credPath = System.getenv("GOOGLE_APPLICATION_CREDENTIALS");
            if (credPath != null && Files.exists(Paths.get(credPath))) {
                GoogleCredentials credentials = GoogleCredentials.fromStream(new FileInputStream(credPath));
                resolvedStorage = StorageOptions.newBuilder()
                        .setCredentials(credentials)
                        .build()
                        .getService();
                log.info("GCS Storage initialized with explicit credentials from {}", credPath);
            } else {
                resolvedStorage = StorageOptions.getDefaultInstance().getService();
                log.info("GCS Storage initialized with default credentials (GOOGLE_APPLICATION_CREDENTIALS={})", credPath);
            }
        } catch (Exception e) {
            log.warn("Failed to load GCP credentials, falling back to default: {}", e.getMessage());
            resolvedStorage = StorageOptions.getDefaultInstance().getService();
        }
        this.storage = resolvedStorage;
    }

    public void upload(String channel, String messageId, String payload) {
        StoredFileReference storedFileReference = store(channel, messageId, payload, "application/json", "json");
        log.info("Archived message {} to {} at {}", messageId, storedFileReference.storageType(), storedFileReference.path());
    }

    public StoredFileReference storeInboundFile(String originalFilename, String messageId, String payload) {
        String extension = extractExtension(originalFilename);
        String safeChannel = "incoming";
        String contentType = "text/plain";
        return store(safeChannel, messageId, payload, contentType, extension);
    }

    public String readFileContent(String storageType, String location) {
        try {
            if (STORAGE_TYPE_GCS.equalsIgnoreCase(storageType)) {
                Blob blob = storage.get(BlobId.of(bucket, location));
                if (blob == null) {
                    throw new IllegalStateException("GCS object not found: " + location);
                }
                return new String(blob.getContent(), StandardCharsets.UTF_8);
            }

            return Files.readString(Paths.get(location), StandardCharsets.UTF_8);
        } catch (IOException e) {
            throw new IllegalStateException("Failed to read stored file from " + location, e);
        }
    }

    public Map<String, Object> buildFinalizeEvent(StoredFileReference storedFileReference, String messageId, String originalFilename, long fileSize) {
        Map<String, Object> event = new HashMap<>();
        event.put("messageId", messageId);
        event.put("fileName", originalFilename);
        event.put("storageType", storedFileReference.storageType());
        event.put("bucket", storedFileReference.bucket());
        event.put("objectPath", storedFileReference.path());
        event.put("localPath", storedFileReference.localPath());
        event.put("contentType", storedFileReference.contentType());
        event.put("size", fileSize);
        event.put("eventType", "OBJECT_FINALIZE");
        event.put("timestamp", System.currentTimeMillis());
        return event;
    }

    private StoredFileReference store(String channel, String messageId, String payload, String contentType, String extension) {
        String safeMessageId = (messageId == null || messageId.isBlank()) ? "unknown" : messageId;
        String safeExtension = (extension == null || extension.isBlank()) ? "txt" : extension;
        String objectName = String.format("%s/%s/%d-%s.%s", prefix, channel, System.currentTimeMillis(), safeMessageId, safeExtension);

        if (isCloudMode() && bucket != null && !bucket.isBlank()) {
            try {
                BlobId blobId = BlobId.of(bucket, objectName);
                BlobInfo blobInfo = BlobInfo.newBuilder(blobId).setContentType(contentType).build();
                storage.create(blobInfo, payload == null ? new byte[0] : payload.getBytes(StandardCharsets.UTF_8));
                log.info("Stored file in GCS bucket={}, object={}", bucket, objectName);
                return new StoredFileReference(STORAGE_TYPE_GCS, bucket, objectName, null, contentType);
            } catch (Exception e) {
                log.error("GCS upload failed for bucket={}, object={}: {}", bucket, objectName, e.getMessage(), e);
                throw new IllegalStateException("Failed to store file in GCS: " + e.getMessage(), e);
            }
        }

        try {
            Path baseDirectory = Paths.get(localStorageDirectory, channel);
            Files.createDirectories(baseDirectory);
            Path targetPath = baseDirectory.resolve(String.format("%d-%s.%s", System.currentTimeMillis(), safeMessageId, safeExtension));
            Files.writeString(targetPath, payload == null ? "" : payload, StandardCharsets.UTF_8);
            log.info("Stored file locally at {}", targetPath);
            return new StoredFileReference(STORAGE_TYPE_LOCAL, null, targetPath.toString(), targetPath.toString(), contentType);
        } catch (IOException e) {
            throw new IllegalStateException("Failed to store file locally", e);
        }
    }

    private boolean isCloudMode() {
        return cloudMode;
    }

    private String extractExtension(String originalFilename) {
        if (originalFilename == null || !originalFilename.contains(".")) {
            return "txt";
        }
        return originalFilename.substring(originalFilename.lastIndexOf('.') + 1);
    }

    public String extractMessageIdFromObjectPath(String objectPath) {
        if (objectPath == null || objectPath.isBlank()) {
            return null;
        }

        String fileName = objectPath.substring(objectPath.lastIndexOf('/') + 1);
        int extensionSeparator = fileName.lastIndexOf('.');
        String baseName = extensionSeparator > 0 ? fileName.substring(0, extensionSeparator) : fileName;

        int firstDash = baseName.indexOf('-');
        if (firstDash < 0 || firstDash == baseName.length() - 1) {
            return baseName;
        }

        return baseName.substring(firstDash + 1);
    }

    public record StoredFileReference(String storageType, String bucket, String path, String localPath, String contentType) {
    }
}
