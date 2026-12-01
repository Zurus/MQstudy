package com.example.mq.order.api;

import com.example.mq.common.errors.EventPublishException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.HttpStatus;
import org.springframework.http.ProblemDetail;
import org.springframework.web.bind.MethodArgumentNotValidException;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;

/** Ошибки в формате RFC 7807 ProblemDetail. */
@RestControllerAdvice
public class GlobalExceptionHandler {

    private static final Logger log = LoggerFactory.getLogger(GlobalExceptionHandler.class);

    @ExceptionHandler(NotFoundException.class)
    public ProblemDetail handleNotFound(NotFoundException ex) {
        ProblemDetail problem = ProblemDetail.forStatusAndDetail(HttpStatus.NOT_FOUND, ex.getMessage());
        problem.setTitle("Resource not found");
        return problem;
    }

    @ExceptionHandler(MethodArgumentNotValidException.class)
    public ProblemDetail handleValidation(MethodArgumentNotValidException ex) {
        ProblemDetail problem = ProblemDetail.forStatus(HttpStatus.BAD_REQUEST);
        problem.setTitle("Validation failed");
        problem.setDetail(String.join("; ", ex.getBindingResult().getFieldErrors().stream()
                .map(fe -> fe.getField() + ": " + fe.getDefaultMessage())
                .sorted()
                .toList()));
        return problem;
    }

    @ExceptionHandler(ConflictException.class)
    public ProblemDetail handleConflict(ConflictException ex) {
        ProblemDetail problem = ProblemDetail.forStatusAndDetail(HttpStatus.CONFLICT, ex.getMessage());
        problem.setTitle("State conflict");
        return problem;
    }

    /**
     * Этап 3 (publisher confirms): событие не подтверждено брокером.
     * Закоммиченное состояние заказа остаётся прежним — клиент видит 500 и
     * понимает, что доставка события не гарантирована («молчаливой» потери нет).
     * Полное решение расхождения БД/брокер — outbox (этап 5).
     */
    @ExceptionHandler(EventPublishException.class)
    public ProblemDetail handleEventPublish(EventPublishException ex) {
        log.error("Event was not confirmed by the broker: {}", ex.getMessage());
        ProblemDetail problem = ProblemDetail.forStatusAndDetail(
                HttpStatus.INTERNAL_SERVER_ERROR,
                "Order state is committed, but the event was not confirmed by the broker: "
                        + ex.getMessage());
        problem.setTitle("Event not confirmed by broker");
        return problem;
    }

    /**
     * Остальные исключения — 500.
     */
    @ExceptionHandler(Exception.class)
    public ProblemDetail handleInternal(Exception ex) {
        log.error("Unhandled exception", ex);
        ProblemDetail problem = ProblemDetail.forStatusAndDetail(HttpStatus.INTERNAL_SERVER_ERROR,
                ex.getMessage());
        problem.setTitle("Internal error");
        return problem;
    }
}
