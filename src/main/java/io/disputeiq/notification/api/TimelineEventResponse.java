package io.disputeiq.notification.api;

import io.disputeiq.notification.domain.TimelineEvent;
import java.time.Instant;
import java.util.UUID;

/** Tenant-scoped timeline notification payload exposed via REST and SSE. */
public record TimelineEventResponse(
        String eventId,
        UUID tenantId,
        UUID caseId,
        String topic,
        String summary,
        String payloadJson,
        Instant occurredAt,
        Instant ingestedAt) {

    public static TimelineEventResponse fromDomain(TimelineEvent event) {
        return new TimelineEventResponse(
                event.eventId(),
                event.tenantId().value(),
                event.caseId(),
                event.topic(),
                event.summary(),
                event.payloadJson(),
                event.occurredAt(),
                event.ingestedAt());
    }
}
