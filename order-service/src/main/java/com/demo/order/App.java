package com.demo.order;

import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.http.ResponseEntity;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.client.RestTemplate;

@SpringBootApplication
public class App {
    public static void main(String[] args) { SpringApplication.run(App.class, args); }
}

record Order(Long id, Long productId, int quantity, String status) {}
record OrderEvent(Long orderId, Long productId, int quantity) {}
record InventoryEvent(Long orderId, String type) {}

@RestController
@RequestMapping("/orders")
class OrderController {
    private final Map<Long, Order> repo = new ConcurrentHashMap<>();
    private final AtomicLong seq = new AtomicLong();
    private final RestTemplate rest = new RestTemplate();
    private final KafkaTemplate<String, Object> kafka;
    @Value("${shipping.url}") String shippingUrl;

    OrderController(KafkaTemplate<String, Object> kafka) { this.kafka = kafka; }

    @PostMapping Order create(@RequestBody Order req) {
        var o = new Order(seq.incrementAndGet(), req.productId(), req.quantity(), "PENDING");
        repo.put(o.id(), o);
        kafka.send("order-events", new OrderEvent(o.id(), o.productId(), o.quantity())); // ORDER_CREATED
        return o;
    }
    @GetMapping List<Order> all() { return List.copyOf(repo.values()); }
    @GetMapping("/{id}") ResponseEntity<Order> get(@PathVariable Long id) { return ResponseEntity.ofNullable(repo.get(id)); }

    @KafkaListener(topics = "inventory-events")
    void onInventory(InventoryEvent e) {
        boolean ok = "INVENTORY_RESERVED".equals(e.type());
        repo.computeIfPresent(e.orderId(), (k, o) -> new Order(o.id(), o.productId(), o.quantity(), ok ? "CONFIRMED" : "CANCELLED"));
        if (ok) rest.postForObject(shippingUrl + "/shipments", Map.of("orderId", e.orderId()), String.class); // 同步调用物流
    }
}
