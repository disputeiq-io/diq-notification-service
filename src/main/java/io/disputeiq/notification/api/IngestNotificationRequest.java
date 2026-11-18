package io.disputeiq.notification.api;

import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import java.time.Instant;
import java.util.UUID;

/** Request payload to ingest a Kafka/outbox event into notification timeline / DLQ pipeline. */
public record IngestNotificationRequest(
        String eventId,
        @NotNull UUID caseId,
        @NotBlank String topic,
        @NotBlank String summary,
        String payloadJson,
        Instant occurredAt,
        boolean simulateFailure,
        String failureReason) {}
