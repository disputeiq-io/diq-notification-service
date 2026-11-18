package io.disputeiq.notification.api;

import io.disputeiq.platform.outbox.DeadLetterMessage;
import java.time.Instant;
import java.util.UUID;

/** Dead Letter Queue entry payload exposed for inspection and deterministic replay. */
public record DeadLetterMessageResponse(
        String dlqId,
        UUID tenantId,
        String consumerGroup,
        String originalTopic,
        String dlqTopic,
        String eventId,
        String payloadJson,
        String failureReason,
        Instant failedAt,
        int replayCount,
        Instant lastReplayedAt) {

    public static DeadLetterMessageResponse fromDomain(DeadLetterMessage dlq) {
        return new DeadLetterMessageResponse(
                dlq.dlqId(),
                dlq.tenantId().value(),
                dlq.consumerGroup(),
                dlq.originalTopic(),
                dlq.dlqTopic(),
                dlq.eventId(),
                dlq.payloadJson(),
                dlq.failureReason(),
                dlq.failedAt(),
                dlq.replayCount(),
                dlq.lastReplayedAt());
    }
}
