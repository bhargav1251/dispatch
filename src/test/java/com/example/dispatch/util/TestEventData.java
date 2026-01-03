package com.example.dispatch.util;

import com.example.dispatch.message.OrderCreated;

import java.util.UUID;

public class TestEventData {
  public static OrderCreated createOrderCreatedPayload(UUID uuid, String item) {
    return new OrderCreated(uuid, item);
  }
}
