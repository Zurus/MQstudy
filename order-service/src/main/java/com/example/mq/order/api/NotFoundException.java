package com.example.mq.order.api;

/** Ресурс не найден -> 404 ProblemDetail. */
public class NotFoundException extends RuntimeException {

    public NotFoundException(String message) {
        super(message);
    }
}
