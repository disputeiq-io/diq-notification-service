package io.disputeiq.notification.application;

/** Raised when a tenant tries to access or replay an unknown Dead Letter Queue item. */
public class DlqNotFoundException extends RuntimeException {

    public DlqNotFoundException(String dlqId) {
        super("Dead letter message not found: " + dlqId);
    }
}
