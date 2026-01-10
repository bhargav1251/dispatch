package com.example.dispatch.service;

import com.example.dispatch.message.DispatchCompleted;
import com.example.dispatch.message.DispatchPreparing;
import com.example.dispatch.message.OrderCreated;
import com.example.dispatch.message.OrderDispatched;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

import java.time.LocalDate;
import java.util.Date;
import java.util.UUID;
import java.util.concurrent.ExecutionException;

@Service
@RequiredArgsConstructor
@Slf4j
public class DispatchService {
  private static final String DISPATCH_TOPIC = "order.dispatch";
  private static final String ORDER_DISPATCHED_TOPIC = "dispatch.tracking";
  private final KafkaTemplate<String, Object> kafkaTemplate;
  private static final UUID APPLICATION_ID = UUID.randomUUID();

  public void process(String key, OrderCreated message) throws ExecutionException, InterruptedException {
    log.info("Received order payload: {} key: {}", message, key);
    OrderDispatched orderDispatched = OrderDispatched.builder()
        .orderId(message.getOrderId())
        .proceesedBy(APPLICATION_ID)
        .notes("Dispatched " + message.getItem())
        .build();
    kafkaTemplate.send(DISPATCH_TOPIC, key, orderDispatched).get();

    DispatchPreparing dispatchPreparing = DispatchPreparing.builder().orderId(message.getOrderId()).build();
    kafkaTemplate.send(ORDER_DISPATCHED_TOPIC, key, dispatchPreparing).get();

    // Thread.sleep(10000);

    DispatchCompleted dispatchCompleted = DispatchCompleted.builder().orderId(message.getOrderId()).dispatchedDate(LocalDate.now().toString()).build();
    kafkaTemplate.send(ORDER_DISPATCHED_TOPIC, key, dispatchCompleted).get();
    log.info("sent messages : key: {} orderId {} - processed By {}", key, message.getOrderId(), APPLICATION_ID);

  }
}
