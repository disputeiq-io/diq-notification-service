package io.disputeiq.notification.api;

import io.disputeiq.notification.application.IngestNotificationCommand;
import io.disputeiq.notification.application.NotificationStreamUseCase;
import io.disputeiq.notification.domain.NotificationIngestionResult;
import io.disputeiq.notification.infrastructure.SseNotificationBroadcaster;
import io.disputeiq.platform.tenancy.TenantContext;
import jakarta.validation.Valid;
import java.util.List;
import java.util.UUID;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

/** REST and SSE endpoints for consumer inbox deduplication, timelines, and DLQ replay. */
@RestController
@RequestMapping("/api/v1/notifications")
public class NotificationController {

    private final NotificationStreamUseCase streamUseCase;
    private final SseNotificationBroadcaster broadcaster;

    public NotificationController(
            NotificationStreamUseCase streamUseCase, SseNotificationBroadcaster broadcaster) {
        this.streamUseCase = streamUseCase;
        this.broadcaster = broadcaster;
    }

    @PostMapping("/events")
    public ResponseEntity<NotificationIngestionResponse> ingest(
            @Valid @RequestBody IngestNotificationRequest request) {
        NotificationIngestionResult result =
                streamUseCase.ingest(
                        new IngestNotificationCommand(
                                request.eventId(),
                                request.caseId(),
                                request.topic(),
                                request.summary(),
                                request.payloadJson(),
                                request.occurredAt(),
                                request.simulateFailure(),
                                request.failureReason()));
        return ResponseEntity.status(resolveStatus(result.status()))
                .body(NotificationIngestionResponse.fromDomain(result));
    }

    @GetMapping("/timeline")
    public TimelineListResponse timeline(@RequestParam(required = false) UUID caseId) {
        List<TimelineEventResponse> items =
                streamUseCase.listTimeline(caseId).stream()
                        .map(TimelineEventResponse::fromDomain)
                        .toList();
        return new TimelineListResponse(items);
    }

    @GetMapping(path = "/stream", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    public SseEmitter stream(
            @RequestParam(required = false) UUID caseId,
            @RequestParam(defaultValue = "300000") long timeoutMs) {
        return broadcaster.register(TenantContext.require(), caseId, timeoutMs);
    }

    @GetMapping("/dlq")
    public DlqListResponse listDlq() {
        List<DeadLetterMessageResponse> items =
                streamUseCase.listDlq().stream()
                        .map(DeadLetterMessageResponse::fromDomain)
                        .toList();
        return new DlqListResponse(items);
    }

    @PostMapping("/dlq/{dlqId}/replay")
    public NotificationIngestionResponse replayDlq(@PathVariable String dlqId) {
        return NotificationIngestionResponse.fromDomain(streamUseCase.replayDlq(dlqId));
    }

    private static HttpStatus resolveStatus(NotificationIngestionResult.Status status) {
        if (status == NotificationIngestionResult.Status.PROCESSED) {
            return HttpStatus.CREATED;
        }
        if (status == NotificationIngestionResult.Status.DEAD_LETTERED) {
            return HttpStatus.ACCEPTED;
        }
        return HttpStatus.OK;
    }
}
