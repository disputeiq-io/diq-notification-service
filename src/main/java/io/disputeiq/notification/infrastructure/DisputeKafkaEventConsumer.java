package io.disputeiq.notification.infrastructure;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.disputeiq.events.v1.CloudEventHeaders;
import io.disputeiq.events.v1.TopicNames;
import io.disputeiq.notification.application.IngestNotificationCommand;
import io.disputeiq.notification.application.NotificationStreamUseCase;
import io.disputeiq.platform.tenancy.TenantContext;
import io.disputeiq.platform.tenancy.TenantId;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.format.DateTimeParseException;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.UUID;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.Header;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

/**
 * Kafka consumer ingesting dispute lifecycle CloudEvents into tenant-scoped timelines, live SSE
 * streams, and per-tenant dead-letter storage.
 */
@Component
@ConditionalOnProperty(name = "diq.kafka.enabled", havingValue = "true")
public class DisputeKafkaEventConsumer {

    private static final Logger log = LoggerFactory.getLogger(DisputeKafkaEventConsumer.class);
    private static final String CE_TENANT_ID_HEADER = "ce_tenantid";

    private final NotificationStreamUseCase streamUseCase;
    private final ObjectMapper objectMapper;

    public DisputeKafkaEventConsumer(
            NotificationStreamUseCase streamUseCase, ObjectMapper objectMapper) {
        this.streamUseCase =
                Objects.requireNonNull(streamUseCase, "streamUseCase must not be null");
        this.objectMapper = Objects.requireNonNull(objectMapper, "objectMapper must not be null");
    }

    @KafkaListener(
            topics = {TopicNames.DISPUTE_CASE_FILED_V1, TopicNames.DISPUTE_CASE_STATE_CHANGED_V1},
            groupId = NotificationStreamUseCase.CONSUMER_GROUP)
    public void consume(ConsumerRecord<String, String> record) {
        if (record == null) {
            return;
        }
        TenantId tenantId = parseTenantId(headerAsString(record, CE_TENANT_ID_HEADER));
        if (tenantId == null) {
            log.warn(
                    "Skipping Kafka record with missing or invalid ce_tenantid header: "
                            + "topic={}, partition={}, offset={}",
                    record.topic(),
                    record.partition(),
                    record.offset());
            return;
        }

        String headerEventId = headerAsString(record, CloudEventHeaders.CE_ID);
        String eventType = headerAsString(record, CloudEventHeaders.CE_TYPE);
        Instant headerOccurredAt = parseInstant(headerAsString(record, CloudEventHeaders.CE_TIME));
        String payloadJson = record.value();

        JsonNode root = parseJsonObject(payloadJson);
        if (root == null) {
            String fallbackEventId = fallbackEventId(headerEventId, record);
            recordDlq(
                    tenantId,
                    fallbackEventId,
                    fallbackCaseId(record.key(), tenantId),
                    record.topic(),
                    eventType,
                    payloadJson,
                    headerOccurredAt,
                    "Malformed or empty Kafka JSON payload");
            return;
        }

        String resolvedEventId =
                firstNonBlank(
                        headerEventId, textOrNull(root, "eventId"), fallbackEventId(null, record));
        Instant occurredAt =
                headerOccurredAt != null
                        ? headerOccurredAt
                        : parseInstant(textOrNull(root, "occurredAt"));
        UUID caseId = parseUuid(firstNonBlank(textOrNull(root, "caseId"), record.key()));
        if (caseId == null) {
            recordDlq(
                    tenantId,
                    resolvedEventId,
                    tenantId.value(),
                    record.topic(),
                    eventType,
                    payloadJson,
                    occurredAt,
                    "Missing or invalid caseId UUID");
            return;
        }

        String externalReference =
                firstNonBlank(
                        textOrNull(root, "externalReference"), textOrNull(root, "networkCaseId"));
        String state = firstNonBlank(textOrNull(root, "state"), textOrNull(root, "newState"));
        String reasonCode = textOrNull(root, "reasonCode");
        String summary =
                buildSummary(record.topic(), eventType, externalReference, state, reasonCode);

        IngestNotificationCommand command =
                new IngestNotificationCommand(
                        resolvedEventId,
                        caseId,
                        record.topic(),
                        summary,
                        payloadJson,
                        occurredAt,
                        false,
                        null);
        TenantContext.runWith(tenantId, () -> streamUseCase.ingest(command));
    }

    private void recordDlq(
            TenantId tenantId,
            String eventId,
            UUID caseId,
            String topic,
            String eventType,
            String payloadJson,
            Instant occurredAt,
            String failureReason) {
        String label = firstNonBlank(eventType, topic, "dispute.event");
        IngestNotificationCommand command =
                new IngestNotificationCommand(
                        eventId,
                        caseId,
                        topic,
                        "Dead-lettered Kafka event [" + label + "]",
                        payloadJson,
                        occurredAt,
                        true,
                        failureReason);
        log.warn(
                "Dead-lettering Kafka record for tenant={}, topic={}, eventId={}, reason={}",
                tenantId,
                topic,
                eventId,
                failureReason);
        TenantContext.runWith(tenantId, () -> streamUseCase.ingest(command));
    }

    private JsonNode parseJsonObject(String payloadJson) {
        if (payloadJson == null || payloadJson.isBlank()) {
            return null;
        }
        try {
            JsonNode node = objectMapper.readTree(payloadJson);
            return node != null && node.isObject() ? node : null;
        } catch (JsonProcessingException ex) {
            return null;
        }
    }

    private static String buildSummary(
            String topic,
            String eventType,
            String externalReference,
            String state,
            String reasonCode) {
        String label = firstNonBlank(eventType, topic, "dispute.event");
        List<String> details = new ArrayList<>();
        if (externalReference != null) {
            details.add("ref=" + externalReference);
        }
        if (state != null) {
            details.add("state=" + state);
        }
        if (reasonCode != null) {
            details.add("reason=" + reasonCode);
        }
        if (details.isEmpty()) {
            return "Kafka event [" + label + "]";
        }
        return "Kafka event [" + label + "] (" + String.join(", ", details) + ")";
    }

    private static String headerAsString(ConsumerRecord<String, String> record, String headerName) {
        Header header = record.headers().lastHeader(headerName);
        if (header == null || header.value() == null) {
            return null;
        }
        String value = new String(header.value(), StandardCharsets.UTF_8).strip();
        return value.isEmpty() ? null : value;
    }

    private static TenantId parseTenantId(String raw) {
        if (raw == null || raw.isBlank()) {
            return null;
        }
        try {
            return TenantId.of(raw);
        } catch (IllegalArgumentException ex) {
            return null;
        }
    }

    private static UUID parseUuid(String raw) {
        if (raw == null || raw.isBlank()) {
            return null;
        }
        try {
            return UUID.fromString(raw.strip());
        } catch (IllegalArgumentException ex) {
            return null;
        }
    }

    private static Instant parseInstant(String raw) {
        if (raw == null || raw.isBlank()) {
            return null;
        }
        try {
            return Instant.parse(raw.strip());
        } catch (DateTimeParseException ex) {
            return null;
        }
    }

    private static UUID fallbackCaseId(String recordKey, TenantId tenantId) {
        UUID parsedKey = parseUuid(recordKey);
        return parsedKey != null ? parsedKey : tenantId.value();
    }

    private static String fallbackEventId(
            String headerEventId, ConsumerRecord<String, String> record) {
        if (headerEventId != null && !headerEventId.isBlank()) {
            return headerEventId;
        }
        return record.topic() + ":" + record.partition() + ":" + record.offset();
    }

    private static String textOrNull(JsonNode root, String fieldName) {
        JsonNode child = root.get(fieldName);
        if (child == null || child.isNull()) {
            return null;
        }
        String value = child.asText();
        return value == null || value.isBlank() ? null : value.strip();
    }

    private static String firstNonBlank(String... candidates) {
        for (String candidate : candidates) {
            if (candidate != null && !candidate.isBlank()) {
                return candidate.strip();
            }
        }
        return null;
    }
}
