package com.example.dispatch.service;

import com.example.dispatch.message.DispatchPreparing;
import com.example.dispatch.message.OrderCreated;
import com.example.dispatch.message.OrderDispatched;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;

import java.util.UUID;
import java.util.concurrent.CompletableFuture;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;


@ExtendWith(MockitoExtension.class)
class DispatchServiceTest {
  // @InjectMocks creates an instance of DispatchService and injects all @Mock dependencies into it
  // This is the class under test that contains the actual logic we want to verify
  @InjectMocks
  private DispatchService dispatchService;
  // @Mock creates a mock object of KafkaTemplate that simulates its behavior
  // This is a dependency that will be injected into dispatchService, allowing us to verify interactions without real Kafka calls
  @Mock
  private KafkaTemplate<String, Object> kafkaTemplate;

  @BeforeEach
  void setUp() {
    CompletableFuture<SendResult<String, Object>> future = CompletableFuture.completedFuture(null);
    when(kafkaTemplate.send(anyString(), any(OrderDispatched.class))).thenReturn(future);
    when(kafkaTemplate.send(anyString(), any(DispatchPreparing.class))).thenReturn(future);
  }

  @Test
  void process() throws Exception{
    OrderCreated payload = new OrderCreated(UUID.randomUUID(), UUID.randomUUID().toString());
    String key = UUID.randomUUID().toString();
    dispatchService.process(key, payload);
    verify(kafkaTemplate, times(1)).send(eq("order.dispatch"), any(OrderDispatched.class));
    verify(kafkaTemplate, times(1)).send(eq("dispatch.tracking"), any(DispatchPreparing.class));
  }
}
