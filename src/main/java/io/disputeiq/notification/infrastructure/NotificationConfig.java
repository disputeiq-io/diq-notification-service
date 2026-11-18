package io.disputeiq.notification.infrastructure;

import io.disputeiq.notification.application.NotificationStreamUseCase;
import io.disputeiq.platform.outbox.InMemoryDeadLetterQueueStore;
import io.disputeiq.platform.outbox.InMemoryInboxDeduplicator;
import io.disputeiq.platform.outbox.InboxDeduplicator;
import java.time.Clock;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/** Infrastructure wiring for inbox deduplication, DLQ replay, and SSE notifications. */
@Configuration
public class NotificationConfig {

    @Bean
    public InboxDeduplicator inboxDeduplicator() {
        return new InMemoryInboxDeduplicator();
    }

    @Bean
    public InMemoryDeadLetterQueueStore deadLetterQueueStore() {
        return new InMemoryDeadLetterQueueStore();
    }

    @Bean
    public NotificationStreamUseCase notificationStreamUseCase(
            InboxDeduplicator inboxDeduplicator,
            InMemoryDeadLetterQueueStore dlqStore,
            Clock clock) {
        return new NotificationStreamUseCase(inboxDeduplicator, dlqStore, clock);
    }
}
