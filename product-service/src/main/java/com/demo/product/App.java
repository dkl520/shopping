package com.demo.product;

import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.http.ResponseEntity;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.web.bind.annotation.*;

@SpringBootApplication
public class App {
    public static void main(String[] args) { SpringApplication.run(App.class, args); }
}

record Product(Long id, String name, int quantity, double price) {}
record OrderEvent(Long orderId, Long productId, int quantity) {}
record InventoryEvent(Long orderId, String type) {}

@RestController
@RequestMapping("/products")
class ProductController {
    private final Map<Long, Product> repo = new ConcurrentHashMap<>(Map.of(1L, new Product(1L, "iPhone", 100, 999.0)));
    private final Set<Long> handled = ConcurrentHashMap.newKeySet(); // 幂等：已处理的订单
    private final KafkaTemplate<String, Object> kafka;

    ProductController(KafkaTemplate<String, Object> kafka) { this.kafka = kafka; }

    @GetMapping List<Product> all() { return List.copyOf(repo.values()); }
    @GetMapping("/{id}") ResponseEntity<Product> get(@PathVariable Long id) { return ResponseEntity.ofNullable(repo.get(id)); }
    @PostMapping Product save(@RequestBody Product p) { repo.put(p.id(), p); return p; }
    @DeleteMapping("/{id}") void delete(@PathVariable Long id) { repo.remove(id); }

    @KafkaListener(topics = "order-events")
    void onOrder(OrderEvent e) {
        if (!handled.add(e.orderId())) return;
        var reserved = new AtomicBoolean();
        repo.computeIfPresent(e.productId(), (k, p) -> {
            if (p.quantity() < e.quantity()) return p;
            reserved.set(true);
            return new Product(p.id(), p.name(), p.quantity() - e.quantity(), p.price());
        });
        kafka.send("inventory-events", new InventoryEvent(e.orderId(), reserved.get() ? "INVENTORY_RESERVED" : "INVENTORY_INSUFFICIENT"));
    }
}
