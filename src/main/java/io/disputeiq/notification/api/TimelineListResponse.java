package io.disputeiq.notification.api;

import java.util.List;

/** Collection envelope for tenant-scoped timeline events. */
public record TimelineListResponse(List<TimelineEventResponse> items) {}
