package io.disputeiq.notification.api;

import io.disputeiq.notification.domain.NotificationIngestionResult;

/** Response describing whether an ingested or replayed event was processed, deduped, or DLQ'd. */
public record NotificationIngestionResponse(
        String status, TimelineEventResponse event, DeadLetterMessageResponse dlq) {

    public static NotificationIngestionResponse fromDomain(NotificationIngestionResult result) {
        return new NotificationIngestionResponse(
                result.status().name(),
                result.timelineEvent() == null
                        ? null
                        : TimelineEventResponse.fromDomain(result.timelineEvent()),
                result.deadLetterMessage() == null
                        ? null
                        : DeadLetterMessageResponse.fromDomain(result.deadLetterMessage()));
    }
}
