package io.disputeiq.notification.domain;

import io.disputeiq.platform.outbox.DeadLetterMessage;
import java.util.Objects;

/** Outcome of processing an incoming event through consumer inbox deduplication and DLQ. */
public record NotificationIngestionResult(
        Status status, TimelineEvent timelineEvent, DeadLetterMessage deadLetterMessage) {

    public NotificationIngestionResult {
        Objects.requireNonNull(status, "status must not be null");
    }

    public static NotificationIngestionResult processed(TimelineEvent event) {
        return new NotificationIngestionResult(Status.PROCESSED, event, null);
    }

    public static NotificationIngestionResult duplicate() {
        return new NotificationIngestionResult(Status.DUPLICATE, null, null);
    }

    public static NotificationIngestionResult deadLettered(DeadLetterMessage deadLetterMessage) {
        return new NotificationIngestionResult(Status.DEAD_LETTERED, null, deadLetterMessage);
    }

    public enum Status {
        PROCESSED,
        DUPLICATE,
        DEAD_LETTERED
    }
}
