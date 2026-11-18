package io.disputeiq.notification.application;

import io.disputeiq.notification.domain.NotificationIngestionResult;
import io.disputeiq.notification.domain.TimelineEvent;
import io.disputeiq.platform.outbox.DeadLetterMessage;
import io.disputeiq.platform.outbox.InMemoryDeadLetterQueueStore;
import io.disputeiq.platform.outbox.InboxDeduplicator;
import io.disputeiq.platform.tenancy.TenantContext;
import io.disputeiq.platform.tenancy.TenantId;
import java.time.Clock;
import java.time.Instant;
import java.util.Comparator;
import java.util.List;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.Consumer;

/** Coordinates inbox deduplication, DLQ capture/replay, and tenant-scoped timeline fan-out. */
public class NotificationStreamUseCase {

    public static final String CONSUMER_GROUP = "diq-notification-service";

    private final InboxDeduplicator inboxDeduplicator;
    private final InMemoryDeadLetterQueueStore dlqStore;
    private final Clock clock;
    private final CopyOnWriteArrayList<TimelineEvent> timeline = new CopyOnWriteArrayList<>();
    private final CopyOnWriteArrayList<Consumer<TimelineEvent>> listeners =
            new CopyOnWriteArrayList<>();
    private final ConcurrentHashMap<String, DlqMetadata> dlqMetadata = new ConcurrentHashMap<>();

    public NotificationStreamUseCase(
            InboxDeduplicator inboxDeduplicator,
            InMemoryDeadLetterQueueStore dlqStore,
            Clock clock) {
        this.inboxDeduplicator =
                Objects.requireNonNull(inboxDeduplicator, "inboxDeduplicator must not be null");
        this.dlqStore = Objects.requireNonNull(dlqStore, "dlqStore must not be null");
        this.clock = Objects.requireNonNull(clock, "clock must not be null");
    }

    public Runnable subscribe(Consumer<TimelineEvent> listener) {
        Objects.requireNonNull(listener, "listener must not be null");
        listeners.add(listener);
        return () -> listeners.remove(listener);
    }

    public NotificationIngestionResult ingest(IngestNotificationCommand command) {
        Objects.requireNonNull(command, "command must not be null");
        TenantId tenantId = TenantContext.require();
        Instant now = clock.instant();
        Instant occurredAt = command.occurredAt() == null ? now : command.occurredAt();
        String eventId =
                (command.eventId() == null || command.eventId().isBlank())
                        ? UUID.randomUUID().toString()
                        : command.eventId().strip();
        String payload =
                (command.payloadJson() == null || command.payloadJson().isBlank())
                        ? "{}"
                        : command.payloadJson();
        String baseTopic = command.topic().strip();

        if (command.simulateFailure()) {
            String reason =
                    (command.failureReason() == null || command.failureReason().isBlank())
                            ? "Simulated downstream transient failure"
                            : command.failureReason().strip();
            DeadLetterMessage dlq =
                    dlqStore.recordFailure(
                            tenantId, CONSUMER_GROUP, baseTopic, eventId, payload, reason, now);
            dlqMetadata.put(
                    dlq.dlqId(),
                    new DlqMetadata(command.caseId(), command.summary().strip(), occurredAt));
            return NotificationIngestionResult.deadLettered(dlq);
        }

        return applyIfNew(
                tenantId,
                eventId,
                command.caseId(),
                baseTopic,
                command.summary().strip(),
                payload,
                occurredAt,
                now);
    }

    public List<TimelineEvent> listTimeline(UUID caseId) {
        TenantId tenantId = TenantContext.require();
        return timeline.stream()
                .filter(event -> event.tenantId().equals(tenantId))
                .filter(event -> caseId == null || event.caseId().equals(caseId))
                .sorted(Comparator.comparing(TimelineEvent::ingestedAt).reversed())
                .toList();
    }

    public List<DeadLetterMessage> listDlq() {
        return dlqStore.listForTenant(TenantContext.require());
    }

    public NotificationIngestionResult replayDlq(String dlqId) {
        TenantId tenantId = TenantContext.require();
        dlqStore.findById(tenantId, dlqId).orElseThrow(() -> new DlqNotFoundException(dlqId));
        Instant now = clock.instant();
        DeadLetterMessage replayed = dlqStore.markReplayed(tenantId, dlqId, now);
        DlqMetadata meta = dlqMetadata.get(dlqId);
        UUID caseId = meta == null ? replayed.tenantId().value() : meta.caseId();
        String summary = meta == null ? "Replayed from " + replayed.dlqTopic() : meta.summary();
        Instant occurredAt = meta == null ? replayed.failedAt() : meta.occurredAt();
        return applyIfNew(
                tenantId,
                replayed.eventId(),
                caseId,
                replayed.originalTopic(),
                summary,
                replayed.payloadJson(),
                occurredAt,
                now);
    }

    private NotificationIngestionResult applyIfNew(
            TenantId tenantId,
            String eventId,
            UUID caseId,
            String topic,
            String summary,
            String payloadJson,
            Instant occurredAt,
            Instant ingestedAt) {
        if (!inboxDeduplicator.tryClaim(CONSUMER_GROUP, eventId, ingestedAt)) {
            return NotificationIngestionResult.duplicate();
        }
        TimelineEvent event =
                new TimelineEvent(
                        eventId,
                        tenantId,
                        caseId,
                        topic,
                        summary,
                        payloadJson,
                        occurredAt,
                        ingestedAt);
        timeline.add(event);
        for (Consumer<TimelineEvent> listener : listeners) {
            listener.accept(event);
        }
        return NotificationIngestionResult.processed(event);
    }

    private record DlqMetadata(UUID caseId, String summary, Instant occurredAt) {}
}
