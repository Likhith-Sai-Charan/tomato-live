package com.tomato.live.controller;

import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;

import java.util.Map;

@RestControllerAdvice
public class GlobalErrorHandler {
    @ExceptionHandler(Exception.class)
    public ResponseEntity<Map<String, Object>> error(Exception e) {
        String msg = e.getMessage() == null ? "Request failed" : e.getMessage();
        String lower = msg.toLowerCase();
        HttpStatus status = lower.contains("not found") ? HttpStatus.NOT_FOUND
                : lower.contains("forbidden") ? HttpStatus.FORBIDDEN
                : lower.contains("unauthorized") ? HttpStatus.UNAUTHORIZED
                : HttpStatus.BAD_REQUEST;
        return ResponseEntity.status(status)
                .body(Map.of("error", Map.of("code", status.name(), "message", msg)));
    }
}