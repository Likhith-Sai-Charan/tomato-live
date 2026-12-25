package com.tomato.live.service;

import com.tomato.live.config.RabbitConfig;
import com.tomato.live.dto.ApiDtos.CreateOrder;
import com.tomato.live.security.JwtService;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.geo.Circle;
import org.springframework.data.geo.Distance;
import org.springframework.data.geo.Metrics;
import org.springframework.data.geo.Point;
import org.springframework.data.redis.connection.RedisGeoCommands;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.security.core.context.SecurityContextHolder;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;

@Service
public class TomatoService {
    private final JdbcTemplate db;
    private final StringRedisTemplate redis;
    private final RabbitTemplate rabbit;
    private final JwtService jwt;

    @Value("${app.eval-enabled:true}")
    private boolean evalEnabled;

    @Value("${app.dispatch-radius-km:8}")
    private double radiusKm;

    @Value("${app.webhook-secret}")
    private String webhookSecret;

    private final Map<UUID, CopyOnWriteArrayList<SseEmitter>> streams = new ConcurrentHashMap<>();

    public TomatoService(
            JdbcTemplate db,
            StringRedisTemplate redis,
            RabbitTemplate rabbit,
            JwtService jwt
    ) {
        this.db = db;
        this.redis = redis;
        this.rabbit = rabbit;
        this.jwt = jwt;
    }

    public record OrderRow(
            UUID id,
            UUID customer,
            UUID restaurant,
            String status,
            BigDecimal total,
            Double lat,
            Double lng,
            UUID rider,
            boolean paid,
            String delayReason
    ) {}

    private final RowMapper<OrderRow> orderMapper = (r, n) -> new OrderRow(
            r.getObject("id", UUID.class),
            r.getObject("customer_id", UUID.class),
            r.getObject("restaurant_id", UUID.class),
            r.getString("status"),
            r.getBigDecimal("total"),
            r.getDouble("delivery_lat"),
            r.getDouble("delivery_lng"),
            (UUID) r.getObject("rider_id"),
            r.getBoolean("paid"),
            r.getString("delay_reason")
    );

    public boolean isEvalEnabled() {
        return evalEnabled;
    }

    public UUID actor() {
        return UUID.fromString((String) SecurityContextHolder.getContext().getAuthentication().getPrincipal());
    }

    public String role() {
        return SecurityContextHolder.getContext().getAuthentication().getAuthorities()
                .iterator().next().getAuthority().replace("ROLE_", "");
    }

    public void require(String... roles) {
        if (Arrays.stream(roles).noneMatch(x -> x.equals(role()))) {
            throw new RuntimeException("forbidden: role not allowed");
        }
    }

    public Map<String, Object> actorJson(UUID id, String role, int capacity) {
        return Map.of("id", id.toString(), "token", jwt.create(id, role), "capacity", capacity);
    }

    public Map<String, Object> customerRestaurant(UUID id, String role) {
        return Map.of("id", id.toString(), "token", jwt.create(id, role));
    }

    public Map<String, Object> createActor(String role, int capacity, double lat, double lng) {
        UUID id = UUID.randomUUID();
        db.update(
                "INSERT INTO actors(id,role,capacity,active,lat,lng,last_seen) VALUES(?,?,?,true,?,?,now())",
                id, role, capacity, lat, lng
        );
        if (role.equals("rider")) {
            location(id, lat, lng);
        }
        return actorJson(id, role, capacity);
    }

    public Map<String, Object> orderJson(OrderRow o) {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("id", o.id().toString());
        m.put("status", o.status());
        m.put("total", o.total());
        m.put("customer_id", o.customer().toString());
        m.put("restaurant_id", o.restaurant().toString());
        m.put("rider_id", o.rider() == null ? null : o.rider().toString());
        m.put("paid", o.paid());
        return m;
    }

    public OrderRow getOrder(UUID id) {
        return db.query("SELECT * FROM orders WHERE id=?", orderMapper, id)
                .stream().findFirst()
                .orElseThrow(() -> new RuntimeException("order not found"));
    }

    @Transactional
    public Map<String, Object> createOrder(String key, CreateOrder req) {
        require("customer");
        if (key == null || key.isBlank()) {
            throw new RuntimeException("Idempotency-Key header required");
        }
        db.query("SELECT pg_advisory_xact_lock(hashtext(?))", rs -> {}, key);
        var old = db.query("SELECT order_id FROM idempotency WHERE key=?", (r, n) -> r.getObject(1, UUID.class), key);
        if (!old.isEmpty()) {
            return orderJson(getOrder(old.get(0)));
        }
        UUID id = UUID.randomUUID();
        db.update(
                "INSERT INTO orders(id,customer_id,restaurant_id,status,total,delivery_lat,delivery_lng) VALUES(?,?,?,'PLACED',?,?,?)",
                id, actor(), req.restaurantId(), req.total(), req.deliveryLat(), req.deliveryLng()
        );
        db.update("INSERT INTO idempotency(key,order_id) VALUES(?,?)", key, id);
        return orderJson(getOrder(id));
    }

    @Transactional
    public void paymentWebhook(String id, String type, UUID orderId, BigDecimal amount) {
        if (!"payment.succeeded".equals(type)) {
            throw new RuntimeException("unsupported payment event");
        }
        int inserted = db.update("INSERT INTO webhook_events(id) VALUES(?) ON CONFLICT DO NOTHING", id);
        if (inserted == 0) {
            return;
        }
        OrderRow o = getOrder(orderId);
        if (o.total().compareTo(amount) != 0) {
            throw new RuntimeException("payment amount mismatch");
        }
        if (!o.paid()) {
            int updated = db.update(
                    "UPDATE orders SET paid=true,status='ACCEPTED',updated_at=now() WHERE id=? AND status='PLACED'",
                    orderId
            );
            if (updated == 1) {
                emit(orderId, Map.of("status", "ACCEPTED"));
            }
        }
    }

    public void publish(UUID id) {
        rabbit.convertAndSend(RabbitConfig.DISPATCH_EXCHANGE, RabbitConfig.DISPATCH_ROUTING_KEY, id.toString());
    }

    public int etaMinutes(double lat1, double lng1, double lat2, double lng2) {
        double dLat = Math.toRadians(lat2 - lat1);
        double dLng = Math.toRadians(lng2 - lng1);
        double a = Math.sin(dLat / 2) * Math.sin(dLat / 2)
                + Math.cos(Math.toRadians(lat1)) * Math.cos(Math.toRadians(lat2))
                * Math.sin(dLng / 2) * Math.sin(dLng / 2);
        double km = 6371 * 2 * Math.atan2(Math.sqrt(a), Math.sqrt(1 - a));
        return Math.max(1, (int) Math.ceil((km / 20.0) * 60.0));
    }

    public void location(UUID id, double lat, double lng) {
        redis.opsForGeo().add(
                "riders:geo",
                new RedisGeoCommands.GeoLocation<>(id.toString(), new Point(lng, lat))
        );
        redis.opsForValue().set("rider:loc:" + id, lat + "," + lng, Duration.ofSeconds(75));
        db.update(
                "UPDATE actors SET lat=?,lng=?,last_seen=now(),active=true WHERE id=? AND role='rider'",
                lat, lng, id
        );
        for (Map<String, Object> row : db.queryForList(
                "SELECT id,delivery_lat,delivery_lng FROM orders WHERE rider_id=? AND status IN ('READY','PICKED_UP')",
                id
        )) {
            UUID orderId = (UUID) row.get("id");
            double dLat = ((Number) row.get("delivery_lat")).doubleValue();
            double dLng = ((Number) row.get("delivery_lng")).doubleValue();
            emit(orderId, Map.of(
                    "rider_location", Map.of("lat", lat, "lng", lng),
                    "eta_minutes", etaMinutes(lat, lng, dLat, dLng)
            ));
        }
    }

    @Transactional
    public void dispatch(UUID orderId) {
        db.query("SELECT id FROM orders WHERE id=? FOR UPDATE", (r, i) -> r.getObject(1, UUID.class), orderId);
        OrderRow o = getOrder(orderId);
        if (!o.paid() || !"READY".equals(o.status()) || o.rider() != null) {
            return;
        }
        Integer pending = db.queryForObject(
                "SELECT count(*) FROM offers WHERE order_id=? AND status='PENDING' AND expires_at>now()",
                Integer.class, orderId
        );
        if (pending != null && pending > 0) {
            return;
        }
        var geo = redis.opsForGeo().radius(
                "riders:geo",
                new Circle(new Point(o.lng(), o.lat()), new Distance(radiusKm, Metrics.KILOMETERS)),
                RedisGeoCommands.GeoRadiusCommandArgs.newGeoRadiusArgs().sortAscending()
        );
        if (geo == null) {
            return;
        }
        List<String> nearby = geo.getContent().stream().map(x -> x.getContent().getName()).toList();
        for (String rid : nearby) {
            UUID rider = UUID.fromString(rid);
            Integer active = db.queryForObject(
                    "SELECT count(*) FROM orders WHERE rider_id=? AND status IN ('READY','PICKED_UP')",
                    Integer.class, rider
            );
            Integer pendingForRider = db.queryForObject(
                    "SELECT count(*) FROM offers WHERE rider_id=? AND status='PENDING' AND expires_at>now()",
                    Integer.class, rider
            );
            Integer cap = db.query(
                    "SELECT capacity FROM actors WHERE id=? AND role='rider' AND active=true AND last_seen>now()-interval '60 seconds'",
                    (r, i) -> r.getInt(1), rider
            ).stream().findFirst().orElse(null);
            if (cap == null || active == null || pendingForRider == null || (active + pendingForRider) >= cap) {
                continue;
            }
            Integer tried = db.queryForObject(
                    "SELECT count(*) FROM offers WHERE order_id=? AND rider_id=?",
                    Integer.class, orderId, rider
            );
            if (tried != null && tried > 0) {
                continue;
            }
            UUID offer = UUID.randomUUID();
            db.update(
                    "INSERT INTO offers(id,order_id,rider_id,status,expires_at) VALUES(?,?,?,'PENDING',now()+interval '30 seconds')",
                    offer, orderId, rider
            );
            emit(orderId, Map.of("offer_id", offer.toString(), "status", "OFFERED"));
            return;
        }
    }

    @Transactional
    public void accept(UUID rider, UUID offer) {
        db.update(
                "UPDATE offers SET status='EXPIRED' WHERE id=? AND rider_id=? AND status='PENDING' AND expires_at<=now()",
                offer, rider
        );
        var rows = db.query(
                "SELECT order_id FROM offers WHERE id=? AND rider_id=? AND status='PENDING' AND expires_at>now() FOR UPDATE",
                (r, i) -> r.getObject(1, UUID.class), offer, rider
        );
        if (rows.isEmpty()) {
            throw new RuntimeException("offer expired or not found");
        }
        UUID order = rows.get(0);
        db.query("SELECT id FROM actors WHERE id=? FOR UPDATE", (r, i) -> r.getObject(1, UUID.class), rider);
        Integer active = db.queryForObject(
                "SELECT count(*) FROM orders WHERE rider_id=? AND status IN ('READY','PICKED_UP')",
                Integer.class, rider
        );
        Integer cap = db.queryForObject("SELECT capacity FROM actors WHERE id=?", Integer.class, rider);
        if (active == null || cap == null || active >= cap) {
            throw new RuntimeException("rider capacity reached");
        }
        int updated = db.update(
                "UPDATE orders SET rider_id=?,updated_at=now() WHERE id=? AND rider_id IS NULL AND status='READY'",
                rider, order
        );
        if (updated != 1) {
            throw new RuntimeException("order already assigned");
        }
        db.update("UPDATE offers SET status='ACCEPTED' WHERE id=?", offer);
        db.update(
                "UPDATE offers SET status='CANCELLED' WHERE order_id=? AND id<>? AND status='PENDING'",
                order, offer
        );
        emit(order, Map.of("status", "ASSIGNED", "rider_id", rider.toString()));
    }

    public void expireOffers() {
        List<Map<String, Object>> expired = db.queryForList(
                "UPDATE offers SET status='EXPIRED' WHERE status='PENDING' AND expires_at<=now() RETURNING order_id"
        );
        expired.forEach(x -> publish((UUID) x.get("order_id")));
    }

    public void emit(UUID order, Map<String, Object> event) {
        var list = streams.get(order);
        if (list == null) {
            return;
        }
        for (SseEmitter e : list) {
            try {
                e.send(SseEmitter.event().name("order-update").data(event));
            } catch (Exception ex) {
                e.complete();
                list.remove(e);
            }
        }
    }

    public SseEmitter subscribe(UUID order) {
        SseEmitter e = new SseEmitter(0L);
        var list = streams.computeIfAbsent(order, k -> new CopyOnWriteArrayList<>());
        list.add(e);
        Runnable cleanup = () -> {
            list.remove(e);
            if (list.isEmpty()) {
                streams.remove(order, list);
            }
        };
        e.onCompletion(cleanup);
        e.onTimeout(() -> {
            cleanup.run();
            e.complete();
        });
        e.onError(ex -> cleanup.run());
        return e;
    }

    @Scheduled(fixedDelay = 5000)
    public void sweep() {
        db.update("UPDATE actors SET active=false WHERE role='rider' AND last_seen<now()-interval '60 seconds'");
        expireOffers();
    }

    public Map<String, Object> track(UUID id) {
        OrderRow o = getOrder(id);
        Map<String, Object> m = orderJson(o);
        if (o.rider() != null) {
            List<Map<String, Object>> loc = db.queryForList(
                    "SELECT lat,lng,last_seen FROM actors WHERE id=?", o.rider()
            );
            if (!loc.isEmpty() && loc.get(0).get("lat") != null && loc.get(0).get("lng") != null) {
                double rLat = ((Number) loc.get(0).get("lat")).doubleValue();
                double rLng = ((Number) loc.get(0).get("lng")).doubleValue();
                m.put("rider_location", Map.of("lat", rLat, "lng", rLng));
                m.put("eta_minutes", etaMinutes(rLat, rLng, o.lat(), o.lng()));
            }
        }
        return m;
    }

    public Map<String, Object> support(UUID orderId, String question) {
        OrderRow o = getOrder(orderId);
        String answer = switch (o.status()) {
            case "DELIVERED" -> "Your order has been delivered.";
            case "PICKED_UP" -> "Your rider has picked up the order. Estimated arrival is updating live.";
            case "ASSIGNED" -> "A rider has been assigned and is heading to the restaurant.";
            case "ACCEPTED" -> "The restaurant has accepted your paid order. We are arranging a rider when it is ready.";
            case "PLACED" -> "Your order is awaiting successful payment.";
            case "CANCELLED" -> "Your order has been cancelled.";
            case "READY" -> o.rider() != null
                    ? "Your food is ready and a rider has been assigned to pick it up."
                    : "Your food is ready and dispatch is in progress.";
            default -> "Your order status is " + o.status() + ".";
        };
        String reason = o.delayReason() == null
                ? (o.status().equals("ACCEPTED") || o.status().equals("READY")
                    ? "Dispatch or restaurant preparation may be in progress."
                    : "No delay reason has been recorded.")
                : o.delayReason();
        return Map.of(
                "order_id", orderId.toString(),
                "status", o.status(),
                "answer", answer,
                "delay_reason", reason,
                "source", "orders database"
        );
    }

    public String sign(String timestamp, String raw) {
        try {
            Mac mac = Mac.getInstance("HmacSHA256");
            mac.init(new SecretKeySpec(webhookSecret.getBytes(StandardCharsets.UTF_8), "HmacSHA256"));
            return HexFormat.of().formatHex(mac.doFinal((timestamp + "." + raw).getBytes(StandardCharsets.UTF_8)));
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }
}