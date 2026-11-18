package io.disputeiq.notification.api;

import io.disputeiq.notification.application.DlqNotFoundException;
import java.net.URI;
import org.springframework.http.HttpStatus;
import org.springframework.http.ProblemDetail;
import org.springframework.web.bind.MethodArgumentNotValidException;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;

/** Maps notification and DLQ errors to RFC 9457 {@code application/problem+json}. */
@RestControllerAdvice
public class ApiExceptionHandler {

    @ExceptionHandler(MethodArgumentNotValidException.class)
    public ProblemDetail handleValidation(MethodArgumentNotValidException ex) {
        ProblemDetail problem =
                ProblemDetail.forStatusAndDetail(
                        HttpStatus.BAD_REQUEST, "Notification request validation failed");
        problem.setType(URI.create("https://disputeiq.io/errors/validation-failed"));
        problem.setTitle("Validation Failed");
        return problem;
    }

    @ExceptionHandler(DlqNotFoundException.class)
    public ProblemDetail handleDlqNotFound(DlqNotFoundException ex) {
        ProblemDetail problem =
                ProblemDetail.forStatusAndDetail(HttpStatus.NOT_FOUND, ex.getMessage());
        problem.setType(URI.create("https://disputeiq.io/errors/dlq-not-found"));
        problem.setTitle("Dead Letter Message Not Found");
        return problem;
    }
}
