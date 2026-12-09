package io.disputeiq.notification;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatNoException;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.disputeiq.events.v1.CloudEventHeaders;
import io.disputeiq.events.v1.TopicNames;
import io.disputeiq.notification.application.NotificationStreamUseCase;
import io.disputeiq.notification.domain.TimelineEvent;
import io.disputeiq.notification.infrastructure.DisputeKafkaEventConsumer;
import io.disputeiq.notification.infrastructure.KafkaConsumerConfig;
import io.disputeiq.notification.infrastructure.NotificationConfig;
import io.disputeiq.platform.outbox.DeadLetterMessage;
import io.disputeiq.platform.outbox.InMemoryDeadLetterQueueStore;
import io.disputeiq.platform.outbox.InMemoryInboxDeduplicator;
import io.disputeiq.platform.tenancy.TenantContext;
import io.disputeiq.platform.tenancy.TenantId;
import java.lang.reflect.Method;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.autoconfigure.jackson.JacksonAutoConfiguration;
import org.springframework.boot.autoconfigure.kafka.KafkaAutoConfiguration;
import org.springframework.boot.autoconfigure.kafka.KafkaProperties;
import org.springframework.boot.test.context.ConfigDataApplicationContextInitializer;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.listener.MessageListenerContainer;

class DisputeKafkaEventConsumerTest {

    private static final Instant FIXED_NOW = Instant.parse("2026-12-09T12:00:00Z");

    private NotificationStreamUseCase streamUseCase;
    private DisputeKafkaEventConsumer consumer;

    @BeforeEach
    void setUp() {
        Clock clock = Clock.fixed(FIXED_NOW, ZoneOffset.UTC);
        streamUseCase =
                new NotificationStreamUseCase(
                        new InMemoryInboxDeduplicator(), new InMemoryDeadLetterQueueStore(), clock);
        consumer = new DisputeKafkaEventConsumer(streamUseCase, new ObjectMapper());
    }

    @Test
    void consumesDisputeCaseFiledEventAndEmitsTenantScopedTimelineAndSse() throws Exception {
        TenantId alpha = TenantId.random();
        TenantId beta = TenantId.random();
        UUID caseId = UUID.randomUUID();
        String eventId = "evt-" + UUID.randomUUID();
        Instant occurredAt = Instant.parse("2026-12-09T11:58:00Z");
        List<TimelineEvent> streamed = new ArrayList<>();
        streamUseCase.subscribe(streamed::add);

        String payload =
                """
                {
                  "caseId": "%s",
                  "externalReference": "NET-10042",
                  "state": "OPEN",
                  "reasonCode": "4853",
                  "merchantName": "CloudScale Hosting"
                }
                """
                        .formatted(caseId);

        ConsumerRecord<String, String> record =
                buildRecord(
                        TopicNames.DISPUTE_CASE_FILED_V1,
                        caseId.toString(),
                        payload,
                        alpha.toString(),
                        eventId,
                        TopicNames.DISPUTE_CASE_FILED_V1,
                        occurredAt.toString());

        consumer.consume(record);

        List<TimelineEvent> alphaTimeline =
                TenantContext.callWith(alpha, () -> streamUseCase.listTimeline(caseId));
        List<TimelineEvent> betaTimeline =
                TenantContext.callWith(beta, () -> streamUseCase.listTimeline(caseId));

        assertThat(alphaTimeline).hasSize(1);
        TimelineEvent event = alphaTimeline.getFirst();
        assertThat(event.eventId()).isEqualTo(eventId);
        assertThat(event.tenantId()).isEqualTo(alpha);
        assertThat(event.caseId()).isEqualTo(caseId);
        assertThat(event.topic()).isEqualTo(TopicNames.DISPUTE_CASE_FILED_V1);
        assertThat(event.occurredAt()).isEqualTo(occurredAt);
        assertThat(event.summary()).contains("NET-10042").contains("OPEN").contains("4853");
        assertThat(betaTimeline).isEmpty();
        assertThat(streamed).containsExactly(event);
    }

    @Test
    void fallsBackToRecordKeyForCaseIdOnStateChangedEvent() throws Exception {
        TenantId alpha = TenantId.random();
        UUID caseId = UUID.randomUUID();
        String eventId = "evt-" + UUID.randomUUID();

        String payload =
                """
                {
                  "externalReference": "NET-20099",
                  "state": "REPRESENTMENT",
                  "reasonCode": "10.4"
                }
                """;

        ConsumerRecord<String, String> record =
                buildRecord(
                        TopicNames.DISPUTE_CASE_STATE_CHANGED_V1,
                        caseId.toString(),
                        payload,
                        alpha.toString(),
                        eventId,
                        TopicNames.DISPUTE_CASE_STATE_CHANGED_V1,
                        "2026-12-09T11:59:00Z");

        consumer.consume(record);

        List<TimelineEvent> timeline =
                TenantContext.callWith(alpha, () -> streamUseCase.listTimeline(caseId));
        assertThat(timeline).hasSize(1);
        assertThat(timeline.getFirst().caseId()).isEqualTo(caseId);
        assertThat(timeline.getFirst().topic()).isEqualTo(TopicNames.DISPUTE_CASE_STATE_CHANGED_V1);
        assertThat(timeline.getFirst().summary()).contains("REPRESENTMENT");
    }

    @Test
    void deduplicatesDuplicateCeIdDeliveries() throws Exception {
        TenantId alpha = TenantId.random();
        UUID caseId = UUID.randomUUID();
        String eventId = "evt-dup-" + UUID.randomUUID();
        String payload =
                """
                {
                  "caseId": "%s",
                  "externalReference": "NET-30001",
                  "state": "OPEN",
                  "reasonCode": "4853"
                }
                """
                        .formatted(caseId);

        ConsumerRecord<String, String> first =
                buildRecord(
                        TopicNames.DISPUTE_CASE_FILED_V1,
                        caseId.toString(),
                        payload,
                        alpha.toString(),
                        eventId,
                        TopicNames.DISPUTE_CASE_FILED_V1,
                        FIXED_NOW.toString());
        ConsumerRecord<String, String> duplicate =
                buildRecord(
                        TopicNames.DISPUTE_CASE_FILED_V1,
                        caseId.toString(),
                        payload,
                        alpha.toString(),
                        eventId,
                        TopicNames.DISPUTE_CASE_FILED_V1,
                        FIXED_NOW.toString());

        consumer.consume(first);
        consumer.consume(duplicate);

        List<TimelineEvent> timeline =
                TenantContext.callWith(alpha, () -> streamUseCase.listTimeline(caseId));
        assertThat(timeline).hasSize(1);
    }

    @Test
    void deadLettersMalformedJsonPayloadToTenantDlq() throws Exception {
        TenantId alpha = TenantId.random();
        TenantId beta = TenantId.random();
        String eventId = "evt-bad-" + UUID.randomUUID();

        ConsumerRecord<String, String> malformed =
                buildRecord(
                        TopicNames.DISPUTE_CASE_FILED_V1,
                        null,
                        "{not-valid-json",
                        alpha.toString(),
                        eventId,
                        TopicNames.DISPUTE_CASE_FILED_V1,
                        FIXED_NOW.toString());

        assertThatNoException().isThrownBy(() -> consumer.consume(malformed));

        List<TimelineEvent> alphaTimeline =
                TenantContext.callWith(alpha, () -> streamUseCase.listTimeline(null));
        List<DeadLetterMessage> alphaDlq =
                TenantContext.callWith(alpha, () -> streamUseCase.listDlq());
        List<DeadLetterMessage> betaDlq =
                TenantContext.callWith(beta, () -> streamUseCase.listDlq());

        assertThat(alphaTimeline).isEmpty();
        assertThat(alphaDlq).hasSize(1);
        assertThat(alphaDlq.getFirst().eventId()).isEqualTo(eventId);
        assertThat(alphaDlq.getFirst().originalTopic()).isEqualTo(TopicNames.DISPUTE_CASE_FILED_V1);
        assertThat(alphaDlq.getFirst().dlqTopic()).isEqualTo("dispute.case.filed.v1.dlq");
        assertThat(alphaDlq.getFirst().payloadJson()).isEqualTo("{not-valid-json");
        assertThat(betaDlq).isEmpty();
    }

    @Test
    void deadLettersInvalidCaseIdPayloadToTenantDlq() throws Exception {
        TenantId alpha = TenantId.random();
        String eventId = "evt-bad-case-" + UUID.randomUUID();

        ConsumerRecord<String, String> invalidCase =
                buildRecord(
                        TopicNames.DISPUTE_CASE_STATE_CHANGED_V1,
                        "not-a-uuid",
                        "{\"caseId\":\"still-not-a-uuid\",\"state\":\"CLOSED\"}",
                        alpha.toString(),
                        eventId,
                        TopicNames.DISPUTE_CASE_STATE_CHANGED_V1,
                        FIXED_NOW.toString());

        assertThatNoException().isThrownBy(() -> consumer.consume(invalidCase));

        List<TimelineEvent> alphaTimeline =
                TenantContext.callWith(alpha, () -> streamUseCase.listTimeline(null));
        List<DeadLetterMessage> alphaDlq =
                TenantContext.callWith(alpha, () -> streamUseCase.listDlq());

        assertThat(alphaTimeline).isEmpty();
        assertThat(alphaDlq).hasSize(1);
        assertThat(alphaDlq.getFirst().eventId()).isEqualTo(eventId);
        assertThat(alphaDlq.getFirst().dlqTopic()).isEqualTo("dispute.case.state-changed.v1.dlq");
    }

    @Test
    void rejectsMissingOrInvalidCeTenantIdWithoutMutatingAnyTenantState() throws Exception {
        TenantId alpha = TenantId.random();
        UUID caseId = UUID.randomUUID();
        String validPayload = "{\"caseId\":\"" + caseId + "\",\"state\":\"OPEN\"}";

        ConsumerRecord<String, String> missingTenant =
                buildRecord(
                        TopicNames.DISPUTE_CASE_FILED_V1,
                        caseId.toString(),
                        validPayload,
                        null,
                        "evt-no-tenant",
                        TopicNames.DISPUTE_CASE_FILED_V1,
                        FIXED_NOW.toString());
        ConsumerRecord<String, String> invalidTenant =
                buildRecord(
                        TopicNames.DISPUTE_CASE_FILED_V1,
                        caseId.toString(),
                        validPayload,
                        "not-a-uuid",
                        "evt-bad-tenant",
                        TopicNames.DISPUTE_CASE_FILED_V1,
                        FIXED_NOW.toString());

        assertThatNoException().isThrownBy(() -> consumer.consume(missingTenant));
        assertThatNoException().isThrownBy(() -> consumer.consume(invalidTenant));

        assertThat(TenantContext.callWith(alpha, () -> streamUseCase.listTimeline(null))).isEmpty();
        assertThat(TenantContext.callWith(alpha, () -> streamUseCase.listDlq())).isEmpty();
    }

    @Test
    void kafkaBeansAreGatedByDiqKafkaEnabledProperty() throws Exception {
        ApplicationContextRunner runner =
                new ApplicationContextRunner()
                        .withConfiguration(
                                AutoConfigurations.of(
                                        JacksonAutoConfiguration.class,
                                        KafkaAutoConfiguration.class))
                        .withBean(Clock.class, Clock::systemUTC)
                        .withUserConfiguration(
                                NotificationConfig.class,
                                KafkaConsumerConfig.class,
                                DisputeKafkaEventConsumer.class)
                        .withPropertyValues(
                                "spring.kafka.bootstrap-servers=localhost:9092",
                                "spring.kafka.listener.auto-startup=false",
                                "spring.kafka.admin.auto-create=false");

        runner.run(
                context -> {
                    assertThat(context).doesNotHaveBean(KafkaConsumerConfig.class);
                    assertThat(context).doesNotHaveBean(DisputeKafkaEventConsumer.class);
                    KafkaListenerEndpointRegistry registry =
                            context.getBean(KafkaListenerEndpointRegistry.class);
                    assertThat(registry.getListenerContainers()).isEmpty();
                });

        runner.withPropertyValues("diq.kafka.enabled=true")
                .run(
                        context -> {
                            assertThat(context).hasSingleBean(KafkaConsumerConfig.class);
                            assertThat(context).hasSingleBean(DisputeKafkaEventConsumer.class);
                            KafkaListenerEndpointRegistry registry =
                                    context.getBean(KafkaListenerEndpointRegistry.class);
                            assertThat(registry.getListenerContainers()).hasSize(1);
                            assertThat(
                                            registry.getListenerContainers()
                                                    .iterator()
                                                    .next()
                                                    .isRunning())
                                    .isFalse();
                        });

        Method consumeMethod =
                DisputeKafkaEventConsumer.class.getMethod("consume", ConsumerRecord.class);
        KafkaListener listener = consumeMethod.getAnnotation(KafkaListener.class);
        assertThat(listener).isNotNull();
        assertThat(listener.groupId()).isEqualTo("diq-notification-service");
        assertThat(listener.topics())
                .containsExactlyInAnyOrder(
                        TopicNames.DISPUTE_CASE_FILED_V1, TopicNames.DISPUTE_CASE_STATE_CHANGED_V1);
    }

    @Test
    void listenerAutoStartupFollowsDiqKafkaEnabledWithoutManualOverride() {
        ApplicationContextRunner runner =
                new ApplicationContextRunner()
                        .withInitializer(new ConfigDataApplicationContextInitializer())
                        .withConfiguration(
                                AutoConfigurations.of(
                                        JacksonAutoConfiguration.class,
                                        KafkaAutoConfiguration.class))
                        .withBean(Clock.class, Clock::systemUTC)
                        .withUserConfiguration(
                                NotificationConfig.class,
                                KafkaConsumerConfig.class,
                                DisputeKafkaEventConsumer.class);

        runner.run(
                context -> {
                    KafkaProperties kafkaProperties = context.getBean(KafkaProperties.class);
                    assertThat(kafkaProperties.getListener().isAutoStartup()).isFalse();
                    KafkaListenerEndpointRegistry registry =
                            context.getBean(KafkaListenerEndpointRegistry.class);
                    assertThat(registry.getListenerContainers()).isEmpty();
                });

        runner.withPropertyValues("DIQ_KAFKA_ENABLED=true")
                .run(
                        context -> {
                            KafkaProperties kafkaProperties =
                                    context.getBean(KafkaProperties.class);
                            assertThat(kafkaProperties.getListener().isAutoStartup()).isTrue();
                            KafkaListenerEndpointRegistry registry =
                                    context.getBean(KafkaListenerEndpointRegistry.class);
                            assertThat(registry.getListenerContainers()).hasSize(1);
                            MessageListenerContainer container =
                                    registry.getListenerContainers().iterator().next();
                            assertThat(container.isAutoStartup()).isTrue();
                            container.stop();
                        });
    }

    private static ConsumerRecord<String, String> buildRecord(
            String topic,
            String key,
            String payload,
            String tenantId,
            String eventId,
            String eventType,
            String eventTime) {
        RecordHeaders headers = new RecordHeaders();
        if (tenantId != null) {
            headers.add("ce_tenantid", tenantId.getBytes(StandardCharsets.UTF_8));
        }
        if (eventId != null) {
            headers.add(CloudEventHeaders.CE_ID, eventId.getBytes(StandardCharsets.UTF_8));
        }
        if (eventType != null) {
            headers.add(CloudEventHeaders.CE_TYPE, eventType.getBytes(StandardCharsets.UTF_8));
        }
        if (eventTime != null) {
            headers.add(CloudEventHeaders.CE_TIME, eventTime.getBytes(StandardCharsets.UTF_8));
        }
        return new ConsumerRecord<>(
                topic,
                0,
                0L,
                0L,
                org.apache.kafka.common.record.TimestampType.CREATE_TIME,
                0,
                0,
                key,
                payload,
                headers,
                java.util.Optional.empty());
    }
}
