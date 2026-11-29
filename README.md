# diq-notification-service

Event-driven notification microservice delivering live Server-Sent Events (SSE) case timeline updates, consumer inbox deduplication, and Dead Letter Queue (DLQ) inspection/replay for **DisputeIQ**.

- **Default Port**: `8086`
- **Endpoints**:
  - `POST /api/v1/notifications/events`: Publish case notification/audit events.
  - `GET /api/v1/notifications/timeline`: Query timeline events (filterable by `caseId`).
  - `GET /api/v1/notifications/stream` (`text/event-stream`): Live SSE push notification stream for `diq-web`.
  - `GET /api/v1/notifications/dlq`: List dead-lettered events for the active tenant.
  - `POST /api/v1/notifications/dlq/{dlqId}/replay`: Deterministically replay a DLQ message with inbox idempotency.
  - `GET /api/v1/system/info`: Service & Java 21 virtual-thread telemetry.

## Build & Verify

```powershell
Set-Location D:\Projects\disputeiq\diq-notification-service
.\gradlew.bat check --no-daemon
```
