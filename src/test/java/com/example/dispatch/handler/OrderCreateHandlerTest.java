package com.example.dispatch.handler;

import com.example.dispatch.message.OrderCreated;
import com.example.dispatch.service.DispatchService;
import com.example.dispatch.util.TestEventData;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import java.util.UUID;

import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
@ExtendWith(MockitoExtension.class)
class OrderCreateHandlerTest {
  @Mock
  private DispatchService dispatchService;
  @InjectMocks
  private OrderCreateHandler orderCreateHandler;

  @Test
  void listen() throws Exception{
    OrderCreated payload = TestEventData.createOrderCreatedPayload(UUID.randomUUID(), UUID.randomUUID().toString());
    String key = UUID.randomUUID().toString();
    orderCreateHandler.listen(key, 1, payload);
    verify(dispatchService, times(1)).process(key,payload);
  }
}
