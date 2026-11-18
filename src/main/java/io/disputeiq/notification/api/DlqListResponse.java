package io.disputeiq.notification.api;

import java.util.List;

/** Collection envelope for tenant-scoped DLQ entries. */
public record DlqListResponse(List<DeadLetterMessageResponse> items) {}
