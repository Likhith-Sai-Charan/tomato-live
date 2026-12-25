package com.tomato.live;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.jsonwebtoken.Jwts;
import io.jsonwebtoken.security.Keys;
import jakarta.annotation.PostConstruct;
import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import jakarta.validation.Valid;
import jakarta.validation.constraints.*;
import org.springframework.amqp.core.*;
import org.springframework.amqp.core.Queue;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.data.redis.connection.RedisConnectionFactory;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.http.*;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.scheduling.annotation.EnableScheduling;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.security.authentication.UsernamePasswordAuthenticationToken;
import org.springframework.security.config.annotation.web.builders.HttpSecurity;
import org.springframework.security.config.http.SessionCreationPolicy;
import org.springframework.security.core.authority.SimpleGrantedAuthority;
import org.springframework.security.core.context.SecurityContextHolder;
import org.springframework.security.web.SecurityFilterChain;
import org.springframework.security.web.authentication.UsernamePasswordAuthenticationFilter;
import org.springframework.stereotype.Component;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.filter.OncePerRequestFilter;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import java.io.IOException;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.time.*;
import java.util.*;
import java.util.concurrent.*;

@SpringBootApplication
@EnableScheduling
public class TomatoLiveApplication {
 public static void main(String[] args) { SpringApplication.run(TomatoLiveApplication.class,args); }
 @Bean
 Queue dispatchQueue(){ return new Queue("tomato.dispatch",true); }
 @Bean DirectExchange dispatchExchange(){ return new DirectExchange("tomato.exchange"); }
 @Bean Binding dispatchBinding(){ return BindingBuilder.bind(dispatchQueue()).to(dispatchExchange()).with("dispatch"); }
 @Bean ObjectMapper objectMapper(){ return new ObjectMapper().findAndRegisterModules(); }
 @Bean SecurityFilterChain security(HttpSecurity http, JwtFilter jwt) throws Exception {
  return http.csrf(c->c.disable()).httpBasic(c->c.disable()).formLogin(c->c.disable()).sessionManagement(s->s.sessionCreationPolicy(SessionCreationPolicy.STATELESS)).authorizeHttpRequests(a->a.requestMatchers("/docs","/docs/**","/swagger-ui/**","/v3/api-docs/**","/api/eval/**","/api/payments/webhook","/actuator/health").permitAll().anyRequest().authenticated()).addFilterBefore(jwt,UsernamePasswordAuthenticationFilter.class).build();
 }
}

@Component
class JwtService {
 @Value("${app.jwt-secret}") String secret;
 String create(UUID id,String role){ return Jwts.builder().subject(id.toString()).claim("role",role).issuedAt(new Date()).expiration(new Date(System.currentTimeMillis()+86400000L)).signWith(Keys.hmacShaKeyFor(secret.getBytes(StandardCharsets.UTF_8))).compact(); }
 Map<String,Object> parse(String token){ var c=Jwts.parser().verifyWith(Keys.hmacShaKeyFor(secret.getBytes(StandardCharsets.UTF_8))).build().parseSignedClaims(token).getPayload(); return Map.of("id",c.getSubject(),"role",c.get("role",String.class)); }
}
@Component
class JwtFilter extends OncePerRequestFilter {
 private final JwtService jwt; JwtFilter(JwtService jwt){this.jwt=jwt;}
 @Override protected void doFilterInternal(HttpServletRequest req,HttpServletResponse res,FilterChain chain)throws ServletException,IOException{
  String h=req.getHeader("Authorization"); if(h!=null&&h.startsWith("Bearer ")) try { var p=jwt.parse(h.substring(7)); var auth=new UsernamePasswordAuthenticationToken(p.get("id"),null,List.of(new SimpleGrantedAuthority("ROLE_"+p.get("role")))); SecurityContextHolder.getContext().setAuthentication(auth); } catch(Exception ignored){}
  chain.doFilter(req,res);
 }
}

@RestControllerAdvice
class Errors {
 @ExceptionHandler(Exception.class) ResponseEntity<Map<String,Object>> error(Exception e){ String msg=e.getMessage()==null?"Request failed":e.getMessage(); HttpStatus s=msg.toLowerCase().contains("not found")?HttpStatus.NOT_FOUND:msg.toLowerCase().contains("forbidden")?HttpStatus.FORBIDDEN:msg.toLowerCase().contains("unauthorized")?HttpStatus.UNAUTHORIZED:HttpStatus.BAD_REQUEST; return ResponseEntity.status(s).body(Map.of("error",Map.of("code",s.name(),"message",msg))); }
}

@Service
class TomatoService {
 final JdbcTemplate db; final StringRedisTemplate redis; final RabbitTemplate rabbit; final JwtService jwt; final ObjectMapper mapper;
 @Value("${app.eval-enabled:true}") boolean evalEnabled; boolean isEvalEnabled(){ return evalEnabled; } @Value("${app.dispatch-radius-km:8}") double radiusKm; @Value("${app.webhook-secret}") String webhookSecret;
 final Map<UUID,CopyOnWriteArrayList<SseEmitter>> streams=new ConcurrentHashMap<>();
 TomatoService(JdbcTemplate db,StringRedisTemplate redis,RabbitTemplate rabbit,JwtService jwt,ObjectMapper mapper){this.db=db;this.redis=redis;this.rabbit=rabbit;this.jwt=jwt;this.mapper=mapper;}
 record OrderRow(UUID id,UUID customer,UUID restaurant,String status,BigDecimal total,Double lat,Double lng,UUID rider,boolean paid,String delayReason){}
 RowMapper<OrderRow> orderMapper=(r,n)->new OrderRow(r.getObject("id",UUID.class),r.getObject("customer_id",UUID.class),r.getObject("restaurant_id",UUID.class),r.getString("status"),r.getBigDecimal("total"),r.getDouble("delivery_lat"),r.getDouble("delivery_lng"),(UUID)r.getObject("rider_id"),r.getBoolean("paid"),r.getString("delay_reason"));
 UUID actor(){return UUID.fromString((String)SecurityContextHolder.getContext().getAuthentication().getPrincipal());}
 String role(){return SecurityContextHolder.getContext().getAuthentication().getAuthorities().iterator().next().getAuthority().replace("ROLE_","");}
 void require(String... roles){if(Arrays.stream(roles).noneMatch(x->x.equals(role())))throw new RuntimeException("forbidden: role not allowed");}
 Map<String,Object> actorJson(UUID id,String role,int capacity){return Map.of("id",id.toString(),"token",jwt.create(id,role),"capacity",capacity);}
 Map<String,Object> customerRestaurant(UUID id,String role){return Map.of("id",id.toString(),"token",jwt.create(id,role));}
 Map<String,Object> createActor(String role,int capacity,double lat,double lng){UUID id=UUID.randomUUID();db.update("INSERT INTO actors(id,role,capacity,active,lat,lng,last_seen) VALUES(?,?,?,true,?,?,now())",id,role,capacity,lat,lng);if(role.equals("rider"))location(id,lat,lng);return actorJson(id,role,capacity);}
 Map<String,Object> orderJson(OrderRow o){Map<String,Object> m=new LinkedHashMap<>();m.put("id",o.id.toString());m.put("status",o.status);m.put("total",o.total);m.put("customer_id",o.customer.toString());m.put("restaurant_id",o.restaurant.toString());m.put("rider_id",o.rider==null?null:o.rider.toString());m.put("paid",o.paid);return m;}
 OrderRow getOrder(UUID id){return db.query("SELECT * FROM orders WHERE id=?",orderMapper,id).stream().findFirst().orElseThrow(()->new RuntimeException("order not found"));}
 @Transactional
 Map<String,Object> createOrder(String key,CreateOrder req){require("customer");if(key==null||key.isBlank())throw new RuntimeException("Idempotency-Key header required");db.query("SELECT pg_advisory_xact_lock(hashtext(?))",rs->{},key);var old=db.query("SELECT order_id FROM idempotency WHERE key=?",(r,n)->r.getObject(1,UUID.class),key);if(!old.isEmpty())return orderJson(getOrder(old.get(0)));UUID id=UUID.randomUUID();db.update("INSERT INTO orders(id,customer_id,restaurant_id,status,total,delivery_lat,delivery_lng) VALUES(?,?,?,'PLACED',?,?,?)",id,actor(),req.restaurantId(),req.total(),req.deliveryLat(),req.deliveryLng());db.update("INSERT INTO idempotency(key,order_id) VALUES(?,?)",key,id);return orderJson(getOrder(id));}
 @Transactional
 void paymentWebhook(String id,String type,UUID orderId,BigDecimal amount){if(!"payment.succeeded".equals(type))throw new RuntimeException("unsupported payment event");int inserted=db.update("INSERT INTO webhook_events(id) VALUES(?) ON CONFLICT DO NOTHING",id);if(inserted==0)return;OrderRow o=getOrder(orderId);if(o.total.compareTo(amount)!=0)throw new RuntimeException("payment amount mismatch");if(!o.paid){int updated=db.update("UPDATE orders SET paid=true,status='ACCEPTED',updated_at=now() WHERE id=? AND status='PLACED'",orderId);if(updated==1)emit(orderId,Map.of("status","ACCEPTED"));}}
 void publish(UUID id){rabbit.convertAndSend("tomato.exchange","dispatch",id.toString());}
 int etaMinutes(double lat1,double lng1,double lat2,double lng2){double dLat=Math.toRadians(lat2-lat1),dLng=Math.toRadians(lng2-lng1),a=Math.sin(dLat/2)*Math.sin(dLat/2)+Math.cos(Math.toRadians(lat1))*Math.cos(Math.toRadians(lat2))*Math.sin(dLng/2)*Math.sin(dLng/2),km=6371*2*Math.atan2(Math.sqrt(a),Math.sqrt(1-a));return Math.max(1,(int)Math.ceil((km/20.0)*60.0));}
 void location(UUID id,double lat,double lng){redis.opsForGeo().add("riders:geo",new org.springframework.data.redis.connection.RedisGeoCommands.GeoLocation<>(id.toString(),new org.springframework.data.geo.Point(lng,lat)));redis.opsForValue().set("rider:loc:"+id,lat+","+lng,Duration.ofSeconds(75));db.update("UPDATE actors SET lat=?,lng=?,last_seen=now(),active=true WHERE id=? AND role='rider'",lat,lng,id);for(Map<String,Object> row:db.queryForList("SELECT id,delivery_lat,delivery_lng FROM orders WHERE rider_id=? AND status IN ('READY','PICKED_UP')",id)){UUID orderId=(UUID)row.get("id");double dLat=((Number)row.get("delivery_lat")).doubleValue(),dLng=((Number)row.get("delivery_lng")).doubleValue();emit(orderId,Map.of("rider_location",Map.of("lat",lat,"lng",lng),"eta_minutes",etaMinutes(lat,lng,dLat,dLng)));}}
 @Transactional
 void dispatch(UUID orderId){OrderRow o=getOrder(orderId);db.query("SELECT id FROM orders WHERE id=? FOR UPDATE",(r,i)->r.getObject(1,UUID.class),orderId);o=getOrder(orderId);if(!o.paid||!"READY".equals(o.status)||o.rider!=null)return;Integer pending=db.queryForObject("SELECT count(*) FROM offers WHERE order_id=? AND status='PENDING' AND expires_at>now()",Integer.class,orderId);if(pending>0)return;var geo=redis.opsForGeo().radius("riders:geo",new org.springframework.data.geo.Circle(new org.springframework.data.geo.Point(o.lng,o.lat),new org.springframework.data.geo.Distance(radiusKm,org.springframework.data.geo.Metrics.KILOMETERS)),org.springframework.data.redis.connection.RedisGeoCommands.GeoRadiusCommandArgs.newGeoRadiusArgs().sortAscending());if(geo==null)return;List<String> nearby=geo.getContent().stream().map(x->x.getContent().getName()).toList();for(String rid:nearby){UUID rider=UUID.fromString(rid);Integer active=db.queryForObject("SELECT count(*) FROM orders WHERE rider_id=? AND status IN ('READY','PICKED_UP')",Integer.class,rider);Integer cap=db.query("SELECT capacity FROM actors WHERE id=? AND role='rider' AND active=true AND last_seen>now()-interval '60 seconds'",(r,i)->r.getInt(1),rider).stream().findFirst().orElse(null);if(cap==null||active==null||active>=cap)continue;Integer tried=db.queryForObject("SELECT count(*) FROM offers WHERE order_id=? AND rider_id=?",Integer.class,orderId,rider);if(tried>0)continue;UUID offer=UUID.randomUUID();db.update("INSERT INTO offers(id,order_id,rider_id,status,expires_at) VALUES(?,?,?,'PENDING',now()+interval '30 seconds')",offer,orderId,rider);emit(orderId,Map.of("offer_id",offer.toString(),"status","OFFERED"));return;}}
 @Transactional
 void accept(UUID rider,UUID offer){int n=db.update("UPDATE offers SET status='EXPIRED' WHERE id=? AND rider_id=? AND status='PENDING' AND expires_at<=now()",offer,rider);var rows=db.query("SELECT order_id FROM offers WHERE id=? AND rider_id=? AND status='PENDING' AND expires_at>now() FOR UPDATE",(r,i)->r.getObject(1,UUID.class),offer,rider);if(rows.isEmpty())throw new RuntimeException("offer expired or not found");UUID order=rows.get(0);db.query("SELECT id FROM actors WHERE id=? FOR UPDATE",(r,i)->r.getObject(1,UUID.class),rider);Integer active=db.queryForObject("SELECT count(*) FROM orders WHERE rider_id=? AND status IN ('READY','PICKED_UP')",Integer.class,rider);Integer cap=db.queryForObject("SELECT capacity FROM actors WHERE id=?",Integer.class,rider);if(active>=cap)throw new RuntimeException("rider capacity reached");int updated=db.update("UPDATE orders SET rider_id=?,updated_at=now() WHERE id=? AND rider_id IS NULL AND status='READY'",rider,order);if(updated!=1)throw new RuntimeException("order already assigned");db.update("UPDATE offers SET status='ACCEPTED' WHERE id=?",offer);db.update("UPDATE offers SET status='CANCELLED' WHERE order_id=? AND id<>? AND status='PENDING'",order,offer);emit(order,Map.of("status","ASSIGNED","rider_id",rider.toString()));}
 void expireOffers(){List<Map<String,Object>> expired=db.queryForList("UPDATE offers SET status='EXPIRED' WHERE status='PENDING' AND expires_at<=now() RETURNING order_id");expired.forEach(x->publish((UUID)x.get("order_id")));}
 void emit(UUID order,Map<String,Object> event){var list=streams.get(order);if(list==null)return;for(SseEmitter e:list)try{e.send(SseEmitter.event().name("order-update").data(event));}catch(Exception ex){e.complete();list.remove(e);}}
 SseEmitter subscribe(UUID order){SseEmitter e=new SseEmitter(0L);var list=streams.computeIfAbsent(order,k->new CopyOnWriteArrayList<>());list.add(e);Runnable cleanup=()->{list.remove(e);if(list.isEmpty())streams.remove(order,list);};e.onCompletion(cleanup);e.onTimeout(()->{cleanup.run();e.complete();});e.onError(ex->cleanup.run());return e;}
 @Scheduled(fixedDelay=5000) void sweep(){db.update("UPDATE actors SET active=false WHERE role='rider' AND last_seen<now()-interval '60 seconds'");expireOffers();}
 Map<String,Object> track(UUID id){OrderRow o=getOrder(id);Map<String,Object> m=orderJson(o);if(o.rider!=null){List<Map<String,Object>> loc=db.queryForList("SELECT lat,lng,last_seen FROM actors WHERE id=?",o.rider);if(!loc.isEmpty()&&loc.get(0).get("lat")!=null&&loc.get(0).get("lng")!=null){double rLat=((Number)loc.get(0).get("lat")).doubleValue(),rLng=((Number)loc.get(0).get("lng")).doubleValue();m.put("rider_location",Map.of("lat",rLat,"lng",rLng));m.put("eta_minutes",etaMinutes(rLat,rLng,o.lat,o.lng));}}return m;}
 Map<String,Object> support(UUID orderId,String question){OrderRow o=getOrder(orderId);String answer=switch(o.status){case "DELIVERED"->"Your order has been delivered.";case "PICKED_UP"->"Your rider has picked up the order. Estimated arrival is about 8 minutes.";case "ASSIGNED"->"A rider has been assigned and is heading to the restaurant.";case "ACCEPTED"->"The restaurant has accepted your paid order. We are arranging a rider when it is ready.";case "PLACED"->"Your order is awaiting successful payment.";case "READY"->o.rider!=null?"Your food is ready and a rider has been assigned to pick it up.":"Your food is ready and dispatch is in progress.";default->"Your order status is "+o.status+".";};String reason=o.delayReason==null?(o.status.equals("ACCEPTED")||o.status.equals("READY")?"Dispatch or restaurant preparation may be in progress.":"No delay reason has been recorded."):o.delayReason;return Map.of("order_id",orderId.toString(),"status",o.status,"answer",answer,"delay_reason",reason,"source","orders database");}
 String sign(String timestamp,String raw){try{Mac mac=Mac.getInstance("HmacSHA256");mac.init(new SecretKeySpec(webhookSecret.getBytes(StandardCharsets.UTF_8),"HmacSHA256"));return HexFormat.of().formatHex(mac.doFinal((timestamp+"."+raw).getBytes(StandardCharsets.UTF_8)));}catch(Exception e){throw new RuntimeException(e);}}
}

record CreateOrder(@NotNull UUID restaurantId,@NotNull @DecimalMin("0.01") BigDecimal total,@DecimalMin("-90") @DecimalMax("90") double deliveryLat,@DecimalMin("-180") @DecimalMax("180") double deliveryLng){}
record StatusRequest(@NotBlank String status,String delayReason){}
record LocationRequest(@DecimalMin("-90") @DecimalMax("90") double lat,@DecimalMin("-180") @DecimalMax("180") double lng){}
record SupportRequest(@NotNull UUID orderId,@NotBlank String question){}
record PaymentData(UUID order_id,BigDecimal amount){}
record PaymentBody(String id,String type,PaymentData data){}

@RestController
@RequestMapping("/api")
class ApiController {
 final TomatoService s; final JdbcTemplate db; ApiController(TomatoService s,JdbcTemplate db){this.s=s;this.db=db;}
 @PostMapping("/eval/actors") Map<String,Object> actors(@RequestBody Map<String,Object> b){if(!s.isEvalEnabled())throw new RuntimeException("eval endpoints disabled");int nr=((Number)b.getOrDefault("riders",0)).intValue(),ns=((Number)b.getOrDefault("restaurants",0)).intValue(),nc=((Number)b.getOrDefault("customers",0)).intValue(),cap=((Number)b.getOrDefault("rider_capacity",2)).intValue();Map<?,?> near=(Map<?,?>)b.getOrDefault("near",Map.of("lat",12.9716,"lng",77.5946));double lat=((Number)near.get("lat")).doubleValue(),lng=((Number)near.get("lng")).doubleValue();List<Object> riders=new ArrayList<>(),restaurants=new ArrayList<>(),customers=new ArrayList<>();for(int i=0;i<nr;i++)riders.add(s.createActor("rider",cap,lat+(i*.0001),lng+(i*.0001)));for(int i=0;i<ns;i++){UUID id=UUID.randomUUID();db.update("INSERT INTO actors(id,role,capacity) VALUES(?,'restaurant',0)",id);restaurants.add(s.customerRestaurant(id,"restaurant"));}for(int i=0;i<nc;i++){UUID id=UUID.randomUUID();db.update("INSERT INTO actors(id,role,capacity) VALUES(?,'customer',0)",id);customers.add(s.customerRestaurant(id,"customer"));}return Map.of("riders",riders,"restaurants",restaurants,"customers",customers);}
 @PostMapping("/orders") Map<String,Object> create(@RequestHeader(value="Idempotency-Key",required=false)String key,@Valid @RequestBody CreateOrder req){return s.createOrder(key,req);}
 @GetMapping("/orders/{id}")
 Map<String,Object> get(@PathVariable UUID id) {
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
 Map<String,Object> status(
         @PathVariable UUID id,
         @Valid @RequestBody StatusRequest req) {

  var o = s.getOrder(id);
  String next = req.status().toUpperCase();

  if (next.equals("ACCEPTED")) {
   throw new RuntimeException("payment webhook controls ACCEPTED status");
  }

  boolean allowed =
          (s.role().equals("restaurant")
                  && o.restaurant().equals(s.actor())
                  && o.status().equals("ACCEPTED")
                  && (next.equals("READY") || next.equals("CANCELLED"))) || (s.role().equals("customer") && o.customer().equals(s.actor()) && (o.status().equals("PLACED") || o.status().equals("ACCEPTED")) && next.equals("CANCELLED")) || (s.role().equals("restaurant") && o.restaurant().equals(s.actor()) && o.status().equals("PLACED") && next.equals("CANCELLED"))

                  ||

                  (s.role().equals("rider")
                          && o.rider() != null
                          && o.rider().equals(s.actor())
                          && (
                          (o.status().equals("READY") && next.equals("PICKED_UP"))
                                  ||
                                  (o.status().equals("PICKED_UP") && next.equals("DELIVERED"))
                  ));

  if (!allowed) {
   throw new RuntimeException("illegal status transition or forbidden");
  }

  int updated = db.update(
          "UPDATE orders SET status=?,delay_reason=?,updated_at=now() WHERE id=? AND status=?",
          next,
          req.delayReason(),
          id,
          o.status()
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
 @PostMapping("/riders/{id}/location") Map<String,Object> location(@PathVariable UUID id,@Valid @RequestBody LocationRequest r){s.require("rider");if(!s.actor().equals(id))throw new RuntimeException("forbidden");s.location(id,r.lat(),r.lng());return Map.of("ok",true);}
 @GetMapping("/riders/{id}/offers") Map<String,Object> offers(@PathVariable UUID id){s.require("rider","admin");if(!s.actor().equals(id)&&!s.role().equals("admin"))throw new RuntimeException("forbidden");return Map.of("offers",db.queryForList("SELECT id AS offer_id,order_id FROM offers WHERE rider_id=? AND status='PENDING' AND expires_at>now() ORDER BY created_at",id).stream().map(x->Map.of("offer_id",x.get("offer_id").toString(),"order_id",x.get("order_id").toString())).toList());}
 @PostMapping("/riders/{id}/offers/{offerId}/accept") Map<String,Object> accept(@PathVariable UUID id,@PathVariable UUID offerId){s.require("rider");if(!s.actor().equals(id))throw new RuntimeException("forbidden");s.accept(id,offerId);return Map.of("accepted",true);}
 @PostMapping("/payments/webhook") ResponseEntity<?> payment(@RequestHeader("X-Signature")String signature,@RequestBody String raw)throws Exception{String t=Arrays.stream(signature.split(",")).filter(x->x.startsWith("t=")).findFirst().orElseThrow().substring(2);String v=Arrays.stream(signature.split(",")).filter(x->x.startsWith("v1=")).findFirst().orElseThrow().substring(3);long ts=Long.parseLong(t);if(Math.abs(Instant.now().getEpochSecond()-ts)>300)throw new RuntimeException("webhook timestamp outside tolerance");if(!MessageDigest.isEqual(v.getBytes(StandardCharsets.UTF_8),s.sign(t,raw).getBytes(StandardCharsets.UTF_8)))throw new RuntimeException("invalid webhook signature");PaymentBody body=new com.fasterxml.jackson.databind.ObjectMapper().readValue(raw,PaymentBody.class);s.paymentWebhook(body.id(),body.type(),body.data().order_id(),body.data().amount());return ResponseEntity.ok(Map.of("received",true));}
 @GetMapping(value="/orders/{id}/track",produces=MediaType.TEXT_EVENT_STREAM_VALUE) SseEmitter track(@PathVariable UUID id){var o=s.getOrder(id);if(!o.customer().equals(s.actor())&&!s.role().equals("admin"))throw new RuntimeException("forbidden");SseEmitter e=s.subscribe(id);try{e.send(SseEmitter.event().name("snapshot").data(s.track(id)));}catch(IOException ex){e.completeWithError(ex);}return e;}
 @PostMapping("/support/ask") Map<String,Object> support(@Valid @RequestBody SupportRequest req){var o=s.getOrder(req.orderId());if(!o.customer().equals(s.actor())&&!s.role().equals("admin"))throw new RuntimeException("forbidden");return s.support(req.orderId(),req.question());}
}

@Component
class DispatchWorker {
 final TomatoService s; DispatchWorker(TomatoService s){this.s=s;}
 @RabbitListener(queues="tomato.dispatch") public void dispatch(String id){try{s.dispatch(UUID.fromString(id));}catch(Exception e){System.err.println("Dispatch failed for "+id+": "+e.getMessage());}}
}
