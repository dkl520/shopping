package com.demo.product;

import org.junit.jupiter.api.Test;
import org.springframework.kafka.core.KafkaTemplate;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;

class ProductControllerTest {
    @Test
    void reservesInventoryAndPublishesResult() {
        @SuppressWarnings("unchecked")
        KafkaTemplate<String, Object> kafka = mock(KafkaTemplate.class);
        var controller = new ProductController(kafka);

        controller.onOrder(new OrderEvent(10L, 1L, 2));

        assertEquals(98, controller.get(1L).getBody().quantity());
        verify(kafka).send("inventory-events", new InventoryEvent(10L, "INVENTORY_RESERVED"));
    }
}