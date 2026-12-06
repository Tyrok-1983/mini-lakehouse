package com.example.generator;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

class EventFactoryTest {

    private final ObjectMapper mapper = new ObjectMapper();
    private final EventFactory factory = new EventFactory();

    @Test
    void validEventV1HasRequiredFields() throws Exception {
        JsonNode node = mapper.readTree(factory.next(1, 0));
        assertTrue(node.get("order_id").asLong() > 0);
        assertTrue(node.get("customer_id").asLong() > 0);
        assertTrue(node.get("amount").asDouble() >= 0);
        assertFalse(node.get("created_at").asText().isEmpty());
    }

    @Test
    void v2EventAddsContractFields() throws Exception {
        JsonNode node = mapper.readTree(factory.next(50, 50));
        assertTrue(node.has("payment_method"));
        assertTrue(node.has("device"));
    }

    @Test
    void invalidEventIsBrokenJson() {
        String raw = factory.nextInvalid();
        assertThrows(Exception.class, () -> mapper.readTree(raw));
    }

    @Test
    void nullAmountEventIsValidJsonWithNull() throws Exception {
        JsonNode node = mapper.readTree(factory.nextNullAmount());
        assertTrue(node.get("amount").isNull());
    }
}
