package io.disputeiq.notification;

import static org.assertj.core.api.Assertions.assertThat;

import io.disputeiq.events.v1.TopicNames;
import io.disputeiq.notification.api.DlqListResponse;
import io.disputeiq.notification.api.IngestNotificationRequest;
import io.disputeiq.notification.api.NotificationIngestionResponse;
import io.disputeiq.notification.api.TimelineListResponse;
import io.disputeiq.platform.tenancy.TenantId;
import io.disputeiq.platform.web.CorrelationHeaders;
import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.net.URI;
import java.net.http.HttpClient;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.http.ProblemDetail;
import org.springframework.http.ResponseEntity;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class NotificationControllerIntegrationTest {

    @LocalServerPort private int port;
    @Autowired private TestRestTemplate restTemplate;

    @Test
    void deduplicatesInboxCapturesAndReplaysDlqAndIsolatesTenants() {
        TenantId alpha = TenantId.random();
        TenantId beta = TenantId.random();
        UUID caseId = UUID.randomUUID();
        String eventId = "evt-" + UUID.randomUUID();

        IngestNotificationRequest firstReq =
                new IngestNotificationRequest(
                        eventId,
                        caseId,
                        TopicNames.DISPUTE_CASE_FILED_V1,
                        "Case filed for CloudScale Hosting",
                        "{\"merchantName\":\"CloudScale Hosting\"}",
                        Instant.parse("2026-11-18T10:00:00Z"),
                        false,
                        null);

        ResponseEntity<NotificationIngestionResponse> first =
                restTemplate.exchange(
                        "/api/v1/notifications/events",
                        HttpMethod.POST,
                        withTenant(alpha, firstReq),
                        NotificationIngestionResponse.class);
        assertThat(first.getStatusCode()).isEqualTo(HttpStatus.CREATED);
        assertThat(first.getBody()).isNotNull();
        assertThat(first.getBody().status()).isEqualTo("PROCESSED");

        // At-least-once duplicate redelivery is safely deduped by consumer inbox.
        ResponseEntity<NotificationIngestionResponse> duplicate =
                restTemplate.exchange(
                        "/api/v1/notifications/events",
                        HttpMethod.POST,
                        withTenant(alpha, firstReq),
                        NotificationIngestionResponse.class);
        assertThat(duplicate.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(duplicate.getBody()).isNotNull();
        assertThat(duplicate.getBody().status()).isEqualTo("DUPLICATE");

        // Simulated transient failure routes to .dlq without corrupting timeline.
        IngestNotificationRequest failingReq =
                new IngestNotificationRequest(
                        "evt-dlq-" + UUID.randomUUID(),
                        caseId,
                        TopicNames.DOCUMENT_EVIDENCE_EXTRACTED_V1,
                        "Evidence extracted for CloudScale receipt",
                        "{\"maskedPanCount\":1}",
                        Instant.parse("2026-11-18T10:01:00Z"),
                        true,
                        "Simulated broker timeout");

        ResponseEntity<NotificationIngestionResponse> deadLettered =
                restTemplate.exchange(
                        "/api/v1/notifications/events",
                        HttpMethod.POST,
                        withTenant(alpha, failingReq),
                        NotificationIngestionResponse.class);
        assertThat(deadLettered.getStatusCode()).isEqualTo(HttpStatus.ACCEPTED);
        assertThat(deadLettered.getBody()).isNotNull();
        assertThat(deadLettered.getBody().status()).isEqualTo("DEAD_LETTERED");
        String dlqId = deadLettered.getBody().dlq().dlqId();
        assertThat(deadLettered.getBody().dlq().dlqTopic())
                .isEqualTo("document.evidence.extracted.v1.dlq");

        ResponseEntity<DlqListResponse> alphaDlq =
                restTemplate.exchange(
                        "/api/v1/notifications/dlq",
                        HttpMethod.GET,
                        withTenant(alpha, null),
                        DlqListResponse.class);
        assertThat(alphaDlq.getBody()).isNotNull();
        assertThat(alphaDlq.getBody().items()).hasSize(1);

        // Tenant Beta cannot view or replay Alpha's DLQ entry.
        ResponseEntity<DlqListResponse> betaDlq =
                restTemplate.exchange(
                        "/api/v1/notifications/dlq",
                        HttpMethod.GET,
                        withTenant(beta, null),
                        DlqListResponse.class);
        assertThat(betaDlq.getBody()).isNotNull();
        assertThat(betaDlq.getBody().items()).isEmpty();

        ResponseEntity<ProblemDetail> betaReplay =
                restTemplate.exchange(
                        "/api/v1/notifications/dlq/" + dlqId + "/replay",
                        HttpMethod.POST,
                        withTenant(beta, null),
                        ProblemDetail.class);
        assertThat(betaReplay.getStatusCode()).isEqualTo(HttpStatus.NOT_FOUND);

        // Tenant Alpha replays DLQ entry deterministically once.
        ResponseEntity<NotificationIngestionResponse> replay =
                restTemplate.exchange(
                        "/api/v1/notifications/dlq/" + dlqId + "/replay",
                        HttpMethod.POST,
                        withTenant(alpha, null),
                        NotificationIngestionResponse.class);
        assertThat(replay.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(replay.getBody()).isNotNull();
        assertThat(replay.getBody().status()).isEqualTo("PROCESSED");

        ResponseEntity<TimelineListResponse> timeline =
                restTemplate.exchange(
                        "/api/v1/notifications/timeline?caseId=" + caseId,
                        HttpMethod.GET,
                        withTenant(alpha, null),
                        TimelineListResponse.class);
        assertThat(timeline.getBody()).isNotNull();
        assertThat(timeline.getBody().items()).hasSize(2);
    }

    @Test
    void streamsLiveTenantScopedEventsOverSseAndRejectsInvalidRequests() throws Exception {
        TenantId alpha = TenantId.random();
        TenantId beta = TenantId.random();
        UUID caseId = UUID.randomUUID();
        List<String> receivedLines = new ArrayList<>();
        CountDownLatch connectedLatch = new CountDownLatch(1);
        CountDownLatch eventLatch = new CountDownLatch(1);

        Thread sseClient =
                Thread.ofVirtual()
                        .start(
                                () -> {
                                    HttpClient client = HttpClient.newHttpClient();
                                    java.net.http.HttpRequest sseRequest =
                                            java.net.http.HttpRequest.newBuilder()
                                                    .uri(
                                                            URI.create(
                                                                    "http://localhost:"
                                                                            + port
                                                                            + "/api/v1/notifications/stream?caseId="
                                                                            + caseId
                                                                            + "&timeoutMs=3000"))
                                                    .header(
                                                            CorrelationHeaders.TENANT_ID,
                                                            alpha.toString())
                                                    .GET()
                                                    .build();
                                    try {
                                        var response =
                                                client.send(
                                                        sseRequest,
                                                        java.net.http.HttpResponse.BodyHandlers
                                                                .ofInputStream());
                                        try (BufferedReader reader =
                                                new BufferedReader(
                                                        new InputStreamReader(
                                                                response.body(),
                                                                StandardCharsets.UTF_8))) {
                                            String line;
                                            while ((line = reader.readLine()) != null) {
                                                synchronized (receivedLines) {
                                                    receivedLines.add(line);
                                                }
                                                if (line.contains("event:connected")) {
                                                    connectedLatch.countDown();
                                                }
                                                if (line.contains("SSE live alert")) {
                                                    eventLatch.countDown();
                                                    break;
                                                }
                                            }
                                        }
                                    } catch (Exception ignored) {
                                        // Stream closed at timeout or completion.
                                    }
                                });

        assertThat(connectedLatch.await(3, TimeUnit.SECONDS)).isTrue();

        // Cross-tenant event must NOT leak to Alpha's SSE listener.
        restTemplate.exchange(
                "/api/v1/notifications/events",
                HttpMethod.POST,
                withTenant(
                        beta,
                        new IngestNotificationRequest(
                                null,
                                caseId,
                                TopicNames.DISPUTE_CASE_STATE_CHANGED_V1,
                                "Cross-tenant leak test",
                                null,
                                null,
                                false,
                                null)),
                NotificationIngestionResponse.class);

        restTemplate.exchange(
                "/api/v1/notifications/events",
                HttpMethod.POST,
                withTenant(
                        alpha,
                        new IngestNotificationRequest(
                                null,
                                caseId,
                                TopicNames.DISPUTE_CASE_STATE_CHANGED_V1,
                                "SSE live alert",
                                "{\"newState\":\"AI_TRIAGE\"}",
                                null,
                                false,
                                null)),
                NotificationIngestionResponse.class);

        assertThat(eventLatch.await(3, TimeUnit.SECONDS)).isTrue();
        sseClient.join(3000);

        synchronized (receivedLines) {
            String joined = String.join("\n", receivedLines);
            assertThat(joined).contains("SSE live alert");
            assertThat(joined).doesNotContain("Cross-tenant leak test");
        }

        ResponseEntity<ProblemDetail> missingTenant =
                restTemplate.getForEntity("/api/v1/notifications/timeline", ProblemDetail.class);
        assertThat(missingTenant.getStatusCode()).isEqualTo(HttpStatus.BAD_REQUEST);

        ResponseEntity<ProblemDetail> badPayload =
                restTemplate.exchange(
                        "/api/v1/notifications/events",
                        HttpMethod.POST,
                        withTenant(
                                alpha,
                                new IngestNotificationRequest(
                                        null, caseId, " ", " ", null, null, false, null)),
                        ProblemDetail.class);
        assertThat(badPayload.getStatusCode()).isEqualTo(HttpStatus.BAD_REQUEST);
    }

    private static <T> HttpEntity<T> withTenant(TenantId tenantId, T body) {
        HttpHeaders headers = new HttpHeaders();
        headers.set(CorrelationHeaders.TENANT_ID, tenantId.toString());
        return new HttpEntity<>(body, headers);
    }
}
