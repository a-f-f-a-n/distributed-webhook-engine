package com.webhook.engine.service;

public class DuplicateEventException extends RuntimeException {

    public DuplicateEventException(String idempotencyKey) {
        super("Duplicate event for idempotencyKey: " + idempotencyKey);
    }
}
