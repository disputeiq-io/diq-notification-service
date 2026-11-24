package io.disputeiq.notification.infrastructure;

import io.disputeiq.notification.application.NotificationStreamUseCase;
import io.disputeiq.notification.domain.TimelineEvent;
import io.disputeiq.platform.tenancy.TenantId;
import java.io.IOException;
import java.time.Instant;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import org.springframework.stereotype.Component;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

/** Tenant- and case-scoped Server-Sent Events hub broadcasting processed timeline updates. */
@Component
public class SseNotificationBroadcaster {

    private final CopyOnWriteArrayList<Subscription> subscriptions = new CopyOnWriteArrayList<>();

    public SseNotificationBroadcaster(NotificationStreamUseCase streamUseCase) {
        Objects.requireNonNull(streamUseCase, "streamUseCase must not be null")
                .subscribe(this::broadcast);
    }

    public SseEmitter register(TenantId tenantId, UUID caseId, long timeoutMillis) {
        Objects.requireNonNull(tenantId, "tenantId must not be null");
        SseEmitter emitter = new SseEmitter(timeoutMillis);
        Subscription subscription = new Subscription(tenantId, caseId, emitter);
        subscriptions.add(subscription);
        emitter.onCompletion(() -> subscriptions.remove(subscription));
        emitter.onTimeout(() -> subscriptions.remove(subscription));
        emitter.onError(ex -> subscriptions.remove(subscription));
        sendConnectedBanner(subscription);
        return emitter;
    }

    public void broadcast(TimelineEvent event) {
        for (Subscription subscription : subscriptions) {
            if (!matches(subscription, event)) {
                continue;
            }
            try {
                SseTimelinePayload payload = SseTimelinePayload.fromDomain(event);
                subscription
                        .emitter()
                        .send(
                                SseEmitter.event()
                                        .id(event.eventId())
                                        .name(event.topic())
                                        .data(payload));
            } catch (IOException | IllegalStateException ex) {
                subscriptions.remove(subscription);
            }
        }
    }

    private void sendConnectedBanner(Subscription subscription) {
        try {
            subscription
                    .emitter()
                    .send(
                            SseEmitter.event()
                                    .name("connected")
                                    .data(
                                            Map.of(
                                                    "tenantId",
                                                    subscription.tenantId().toString(),
                                                    "caseId",
                                                    subscription.caseId() == null
                                                            ? "all"
                                                            : subscription.caseId().toString())));
        } catch (IOException | IllegalStateException ex) {
            subscriptions.remove(subscription);
        }
    }

    private static boolean matches(Subscription subscription, TimelineEvent event) {
        if (!subscription.tenantId().equals(event.tenantId())) {
            return false;
        }
        return subscription.caseId() == null || subscription.caseId().equals(event.caseId());
    }

    private record SseTimelinePayload(
            String eventId,
            UUID tenantId,
            UUID caseId,
            String topic,
            String summary,
            String payloadJson,
            Instant occurredAt,
            Instant ingestedAt) {

        private static SseTimelinePayload fromDomain(TimelineEvent event) {
            return new SseTimelinePayload(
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

    private record Subscription(TenantId tenantId, UUID caseId, SseEmitter emitter) {}
}
