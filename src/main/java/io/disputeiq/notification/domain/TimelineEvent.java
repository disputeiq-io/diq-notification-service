package io.disputeiq.notification.domain;

import io.disputeiq.platform.tenancy.TenantId;
import java.time.Instant;
import java.util.Objects;
import java.util.UUID;

/** Tenant-scoped timeline entry materialised from domain/document events or DLQ replays. */
public record TimelineEvent(
        String eventId,
        TenantId tenantId,
        UUID caseId,
        String topic,
        String summary,
        String payloadJson,
        Instant occurredAt,
        Instant ingestedAt) {

    public TimelineEvent {
        Objects.requireNonNull(eventId, "eventId must not be null");
        Objects.requireNonNull(tenantId, "tenantId must not be null");
        Objects.requireNonNull(caseId, "caseId must not be null");
        Objects.requireNonNull(topic, "topic must not be null");
        Objects.requireNonNull(summary, "summary must not be null");
        Objects.requireNonNull(payloadJson, "payloadJson must not be null");
        Objects.requireNonNull(occurredAt, "occurredAt must not be null");
        Objects.requireNonNull(ingestedAt, "ingestedAt must not be null");
    }
}
