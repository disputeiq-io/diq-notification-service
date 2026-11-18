package io.disputeiq.notification.application;

import java.time.Instant;
import java.util.Objects;
import java.util.UUID;

/** Command representing a Kafka/CloudEvent notification ingested by notification-service. */
public record IngestNotificationCommand(
        String eventId,
        UUID caseId,
        String topic,
        String summary,
        String payloadJson,
        Instant occurredAt,
        boolean simulateFailure,
        String failureReason) {

    public IngestNotificationCommand {
        Objects.requireNonNull(caseId, "caseId must not be null");
        Objects.requireNonNull(topic, "topic must not be null");
        Objects.requireNonNull(summary, "summary must not be null");
    }
}
