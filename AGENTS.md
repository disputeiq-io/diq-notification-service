# diq-notification-service

- **Role**: Live SSE push updates to diq-web, email notifications, and SLA alerts
- **Port**: 8086
- **Backing Store**: Redis fan-out
- **Publishes**: None
- **Consumes**: dispute.*, ai.*, knowledge.source.ingested.v1
- **Verification**: `.\gradlew.bat check`

Follow `.agents/skills/disputeiq-engineering/SKILL.md`.