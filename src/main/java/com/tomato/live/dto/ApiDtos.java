package com.tomato.live.dto;

import jakarta.validation.constraints.DecimalMax;
import jakarta.validation.constraints.DecimalMin;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;

import java.math.BigDecimal;
import java.util.UUID;

public final class ApiDtos {
    private ApiDtos() {}

    public record CreateOrder(
            @NotNull UUID restaurantId,
            @NotNull @DecimalMin("0.01") BigDecimal total,
            @DecimalMin("-90") @DecimalMax("90") double deliveryLat,
            @DecimalMin("-180") @DecimalMax("180") double deliveryLng
    ) {}

    public record StatusRequest(@NotBlank String status, String delayReason) {}

    public record LocationRequest(
            @DecimalMin("-90") @DecimalMax("90") double lat,
            @DecimalMin("-180") @DecimalMax("180") double lng
    ) {}

    public record SupportRequest(@NotNull UUID orderId, @NotBlank String question) {}

    public record PaymentData(UUID order_id, BigDecimal amount) {}

    public record PaymentBody(String id, String type, PaymentData data) {}
}