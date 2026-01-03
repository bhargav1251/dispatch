package com.example.dispatch.handler;

import com.example.dispatch.message.OrderCreated;
import com.example.dispatch.service.DispatchService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Component;

import java.util.concurrent.ExecutionException;

@Component
@Slf4j
@RequiredArgsConstructor
public class OrderCreateHandler {
  private final DispatchService dispatchService;
  @KafkaListener(topics = "order.topic", groupId = "dispatch.order.topic.consumer", id = "orderConsumerClient")
  public void listen(@Header(KafkaHeaders.RECEIVED_KEY) String key, @Header(KafkaHeaders.RECEIVED_PARTITION) Integer partition, @Payload OrderCreated payload) {
    log.info("Received order payload: {} - key: {} - partition: {}", payload, key, partition);
    try {
      dispatchService.process(key, payload);
    } catch (ExecutionException | InterruptedException e) {
      log.error("Error while processing order: {}", payload, e);
    }
  }
}
