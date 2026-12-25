package com.tomato.live.controller;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.tomato.live.dto.ApiDtos.CreateOrder;
import com.tomato.live.dto.ApiDtos.LocationRequest;
import com.tomato.live.dto.ApiDtos.PaymentBody;
import com.tomato.live.dto.ApiDtos.StatusRequest;
import com.tomato.live.dto.ApiDtos.SupportRequest;
import com.tomato.live.service.TomatoService;
import jakarta.validation.Valid;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.UUID;

@RestController
@RequestMapping("/api")
public class ApiController {
    private final TomatoService s;
    private final JdbcTemplate db;
    private final ObjectMapper mapper;

    public ApiController(TomatoService s, JdbcTemplate db, ObjectMapper mapper) {
        this.s = s;
        this.db = db;
        this.mapper = mapper;
    }

    @PostMapping("/eval/actors")
    public Map<String, Object> actors(@RequestBody Map<String, Object> b) {
        if (!s.isEvalEnabled()) {
            throw new RuntimeException("eval endpoints disabled");
        }
        int nr = ((Number) b.getOrDefault("riders", 0)).intValue();
        int ns = ((Number) b.getOrDefault("restaurants", 0)).intValue();
        int nc = ((Number) b.getOrDefault("customers", 0)).intValue();
        int cap = ((Number) b.getOrDefault("rider_capacity", 2)).intValue();
        Map<?, ?> near = (Map<?, ?>) b.getOrDefault("near", Map.of("lat", 12.9716, "lng", 77.5946));
        double lat = ((Number) near.get("lat")).doubleValue();
        double lng = ((Number) near.get("lng")).doubleValue();

        List<Object> riders = new ArrayList<>();
        List<Object> restaurants = new ArrayList<>();
        List<Object> customers = new ArrayList<>();

        for (int i = 0; i < nr; i++) {
            riders.add(s.createActor("rider", cap, lat + (i * 0.0001), lng + (i * 0.0001)));
        }
        for (int i = 0; i < ns; i++) {
            UUID id = UUID.randomUUID();
            db.update("INSERT INTO actors(id,role,capacity) VALUES(?,'restaurant',0)", id);
            restaurants.add(s.customerRestaurant(id, "restaurant"));
        }
        for (int i = 0; i < nc; i++) {
            UUID id = UUID.randomUUID();
            db.update("INSERT INTO actors(id,role,capacity) VALUES(?,'customer',0)", id);
            customers.add(s.customerRestaurant(id, "customer"));
        }
        return Map.of("riders", riders, "restaurants", restaurants, "customers", customers);
    }

    @PostMapping("/orders")
    public Map<String, Object> create(
            @RequestHeader(value = "Idempotency-Key", required = false) String key,
            @Valid @RequestBody CreateOrder req
    ) {
        return s.createOrder(key, req);
    }

    @GetMapping("/orders/{id}")
    public Map<String, Object> get(@PathVariable UUID id) {
        var o = s.getOrder(id);
        if (!o.customer().equals(s.actor())
                && !s.role().equals("admin")
                && !o.restaurant().equals(s.actor())
                && (o.rider() == null || !o.rider().equals(s.actor()))) {
            throw new RuntimeException("forbidden");
        }
        return s.orderJson(o);
    }

    @PostMapping("/orders/{id}/status")
    public Map<String, Object> status(@PathVariable UUID id, @Valid @RequestBody StatusRequest req) {
        var o = s.getOrder(id);
        String next = req.status().toUpperCase();

        if (next.equals("ACCEPTED")) {
            throw new RuntimeException("payment webhook controls ACCEPTED status");
        }

        boolean allowed =
                (s.role().equals("restaurant")
                        && o.restaurant().equals(s.actor())
                        && o.status().equals("ACCEPTED")
                        && (next.equals("READY") || next.equals("CANCELLED")))
                        || (s.role().equals("restaurant")
                        && o.restaurant().equals(s.actor())
                        && o.status().equals("PLACED")
                        && next.equals("CANCELLED"))
                        || (s.role().equals("customer")
                        && o.customer().equals(s.actor())
                        && (o.status().equals("PLACED") || o.status().equals("ACCEPTED"))
                        && next.equals("CANCELLED"))
                        || (s.role().equals("rider")
                        && o.rider() != null
                        && o.rider().equals(s.actor())
                        && ((o.status().equals("READY") && next.equals("PICKED_UP"))
                        || (o.status().equals("PICKED_UP") && next.equals("DELIVERED"))));

        if (!allowed) {
            throw new RuntimeException("illegal status transition or forbidden");
        }

        int updated = db.update(
                "UPDATE orders SET status=?,delay_reason=?,updated_at=now() WHERE id=? AND status=?",
                next, req.delayReason(), id, o.status()
        );
        if (updated != 1) {
            throw new RuntimeException("illegal status transition or concurrent update");
        }

        s.emit(id, Map.of("status", next));
        if (next.equals("READY")) {
            s.publish(id);
        }
        return s.orderJson(s.getOrder(id));
    }

    @PostMapping("/riders/{id}/location")
    public Map<String, Object> location(@PathVariable UUID id, @Valid @RequestBody LocationRequest r) {
        s.require("rider");
        if (!s.actor().equals(id)) {
            throw new RuntimeException("forbidden");
        }
        s.location(id, r.lat(), r.lng());
        return Map.of("ok", true);
    }

    @GetMapping("/riders/{id}/offers")
    public Map<String, Object> offers(@PathVariable UUID id) {
        s.require("rider", "admin");
        if (!s.actor().equals(id) && !s.role().equals("admin")) {
            throw new RuntimeException("forbidden");
        }
        return Map.of("offers", db.queryForList(
                "SELECT id AS offer_id,order_id FROM offers WHERE rider_id=? AND status='PENDING' AND expires_at>now() ORDER BY created_at",
                id
        ).stream().map(x -> Map.of(
                "offer_id", x.get("offer_id").toString(),
                "order_id", x.get("order_id").toString()
        )).toList());
    }

    @PostMapping("/riders/{id}/offers/{offerId}/accept")
    public Map<String, Object> accept(@PathVariable UUID id, @PathVariable UUID offerId) {
        s.require("rider");
        if (!s.actor().equals(id)) {
            throw new RuntimeException("forbidden");
        }
        s.accept(id, offerId);
        return Map.of("accepted", true);
    }

    @PostMapping("/payments/webhook")
    public ResponseEntity<?> payment(
            @RequestHeader("X-Signature") String signature,
            @RequestBody String raw
    ) throws Exception {
        String t = Arrays.stream(signature.split(","))
                .filter(x -> x.startsWith("t=")).findFirst().orElseThrow().substring(2);
        String v = Arrays.stream(signature.split(","))
                .filter(x -> x.startsWith("v1=")).findFirst().orElseThrow().substring(3);
        long ts = Long.parseLong(t);
        if (Math.abs(Instant.now().getEpochSecond() - ts) > 300) {
            throw new RuntimeException("webhook timestamp outside tolerance");
        }
        if (!MessageDigest.isEqual(
                v.getBytes(StandardCharsets.UTF_8),
                s.sign(t, raw).getBytes(StandardCharsets.UTF_8)
        )) {
            throw new RuntimeException("invalid webhook signature");
        }
        PaymentBody body = mapper.readValue(raw, PaymentBody.class);
        s.paymentWebhook(body.id(), body.type(), body.data().order_id(), body.data().amount());
        return ResponseEntity.ok(Map.of("received", true));
    }

    @GetMapping(value = "/orders/{id}/track", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    public SseEmitter track(@PathVariable UUID id) {
        var o = s.getOrder(id);
        if (!o.customer().equals(s.actor()) && !s.role().equals("admin")) {
            throw new RuntimeException("forbidden");
        }
        SseEmitter e = s.subscribe(id);
        try {
            e.send(SseEmitter.event().name("snapshot").data(s.track(id)));
        } catch (IOException ex) {
            e.completeWithError(ex);
        }
        return e;
    }

    @PostMapping("/support/ask")
    public Map<String, Object> support(@Valid @RequestBody SupportRequest req) {
        var o = s.getOrder(req.orderId());
        if (!o.customer().equals(s.actor()) && !s.role().equals("admin")) {
            throw new RuntimeException("forbidden");
        }
        return s.support(req.orderId(), req.question());
    }
}