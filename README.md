# diq-notification-service

Event-driven notification microservice delivering live Server-Sent Events (SSE) case timeline updates, Kafka dispute event consumption, consumer inbox deduplication, and Dead Letter Queue (DLQ) inspection/replay for **DisputeIQ**.

- **Default Port**: `8086`
- **Endpoints**:
  - `POST /api/v1/notifications/events`: Publish case notification/audit events.
  - `GET /api/v1/notifications/timeline`: Query timeline events (filterable by `caseId`).
  - `GET /api/v1/notifications/stream` (`text/event-stream`): Live SSE push notification stream for `diq-web`.
  - `GET /api/v1/notifications/dlq`: List dead-lettered events for the active tenant.
  - `POST /api/v1/notifications/dlq/{dlqId}/replay`: Deterministically replay a DLQ message with inbox idempotency.
  - `GET /api/v1/system/info`: Service & Java 21 virtual-thread telemetry.

## Kafka Event Consumption & DLQ Handling

- **Opt-in Listener Activation**: Controlled by `diq.kafka.enabled` (`DIQ_KAFKA_ENABLED`, default `false`), with `spring.kafka.listener.auto-startup` defaulting to `${DIQ_KAFKA_ENABLED:false}` (overrideable via `SPRING_KAFKA_LISTENER_AUTO_STARTUP`) and `spring.kafka.admin.auto-create=false` so tests and local runs start without requiring a Kafka broker while Kubernetes (`DIQ_KAFKA_ENABLED=true`) starts the listener automatically.
- **Topics & Consumer Group**: `DisputeKafkaEventConsumer` (`groupId: diq-notification-service`) consumes `dispute.case.filed.v1` and `dispute.case.state-changed.v1` from `SPRING_KAFKA_BOOTSTRAP_SERVERS` (`localhost:9092` by default, `auto-offset-reset: earliest`).
- **Tenant Isolation & CloudEvents Headers**: Reads `ce_tenantid`, `ce_id`, `ce_type`, and `ce_time`. Records missing or carrying an invalid UUID `ce_tenantid` are logged and skipped without mutating any tenant timeline or DLQ.
- **Deduplication & Fan-out**: Valid records bind `TenantContext.runWith(tenantId, ...)`, deduplicate `ce_id` via `InboxDeduplicator`, materialize timeline entries for `GET /api/v1/notifications/timeline`, and broadcast live frames over `SseNotificationBroadcaster`.
- **DLQ Routing**: Malformed JSON payloads or payloads without a valid `caseId` UUID (after falling back to `record.key()`) are recorded into that tenant's DLQ (`<topic>.dlq`) for inspection and replay.

## Helm Chart

The Kubernetes Helm chart lives in `chart/` and builds on `../../diq-helm-library` (port `8086`, image `ghcr.io/disputeiq-io/diq-notification-service:0.1.0`, restricted Pod Security context, health probes, PDB, and Istio `AuthorizationPolicy` allowing `cluster.local/ns/diq-apps/sa/diq-gateway`).

```powershell
Set-Location D:\Projects\disputeiq\diq-notification-service
helm dependency build chart
helm lint chart
helm template diq-notification-service chart
```

## Build & Verify

```powershell
Set-Location D:\Projects\disputeiq\diq-notification-service
.\gradlew.bat check bootJar --no-daemon
```
