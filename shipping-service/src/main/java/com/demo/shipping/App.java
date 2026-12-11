package com.demo.shipping;

import java.util.*;
import java.util.concurrent.CopyOnWriteArrayList;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.web.bind.annotation.*;

@SpringBootApplication
public class App {
    public static void main(String[] args) { SpringApplication.run(App.class, args); }
}

record Shipment(Long orderId, String status) {}

@RestController
@RequestMapping("/shipments")
class ShippingController {
    private final List<Shipment> repo = new CopyOnWriteArrayList<>();

    @PostMapping Shipment create(@RequestBody Shipment s) {
        var x = new Shipment(s.orderId(), "SHIPPED");
        repo.add(x);
        return x;
    }
    @GetMapping List<Shipment> all() { return repo; }
}
