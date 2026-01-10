package com.example.dispatch.integration;

import com.example.dispatch.message.DispatchCompleted;
import com.example.dispatch.message.DispatchPreparing;
import com.example.dispatch.message.OrderCreated;
import com.example.dispatch.message.OrderDispatched;
import com.example.dispatch.util.TestEventData;
import lombok.extern.slf4j.Slf4j;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.kafka.annotation.KafkaHandler;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.kafka.test.utils.ContainerTestUtils;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.messaging.support.MessageBuilder;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.ActiveProfiles;

import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static java.util.UUID.randomUUID;
import static org.awaitility.Awaitility.await;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.notNullValue;

@Slf4j
@EmbeddedKafka(controlledShutdown = true)
//@SpringBootTest(classes = KafkaConsumerConfig.class)
@SpringBootTest
@ActiveProfiles("test")
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
public class OrderDispatchIntegrationTest {
  private final static String ORDER_CREATED_TOPIC = "order.topic";
  private final static String ORDER_DISPATCHED_TOPIC = "order.dispatch";
  private final static String DISPATCH_TRACKING_TOPIC = "dispatch.tracking";

  @Autowired
  private KafkaTemplate<String, Object> kafkaTemplate;

  @Autowired
  private EmbeddedKafkaBroker embeddedKafka;

  @Autowired
  private KafkaListenerEndpointRegistry registry;

  @Autowired
  private KafkaTestListener testListener;

  @TestConfiguration
  static class TestConfig {

    @Bean
    public KafkaTestListener testListener() {
      return new KafkaTestListener();
    }
  }

  /**
   * Use this receiver to consume messages from the outbound topics.
   */
  @KafkaListener(groupId = "KafkaIntegrationTest", topics = { DISPATCH_TRACKING_TOPIC, ORDER_DISPATCHED_TOPIC })
  public static class KafkaTestListener {
    AtomicInteger dispatchPreparingCounter = new AtomicInteger(0);
    AtomicInteger orderDispatchedCounter = new AtomicInteger(0);
    AtomicInteger dispatchCompletedCounter = new AtomicInteger(0);

    @KafkaHandler
    void receiveDispatchPreparing(@Header(KafkaHeaders.RECEIVED_KEY) String key, @Payload DispatchPreparing payload) {
      log.debug("Received DispatchPreparing key: " + key + " - payload: " + payload);
      assertThat(key, notNullValue());
      assertThat(payload, notNullValue());
      dispatchPreparingCounter.incrementAndGet();
    }

    @KafkaHandler
    void receiveOrderDispatched(@Header(KafkaHeaders.RECEIVED_KEY) String key, @Payload OrderDispatched payload) {
      log.debug("Received OrderDispatched key: " + key + " - payload: " + payload);
      assertThat(key, notNullValue());
      assertThat(payload, notNullValue());
      orderDispatchedCounter.incrementAndGet();
    }

    @KafkaHandler
    void receiveDispatchCompleted(@Header(KafkaHeaders.RECEIVED_KEY) String key, @Payload DispatchCompleted payload) {
      log.debug("Received DispatchCompleted key: " + key + " - payload: " + payload);
      assertThat(key, notNullValue());
      assertThat(payload, notNullValue());
      dispatchCompletedCounter.incrementAndGet();
    }
  }

  @BeforeEach
  public void setUp() {
    testListener.dispatchPreparingCounter.set(0);
    testListener.orderDispatchedCounter.set(0);
    testListener.dispatchCompletedCounter.set(0);

    // Wait until the partitions are assigned.  The application listener container has one topic and the test
    // listener container has multiple topics, so take that into account when awaiting for topic assignment.
    registry.getListenerContainers().stream()
        .forEach(container -> ContainerTestUtils.waitForAssignment(container,
            container.getContainerProperties().getTopics().length * embeddedKafka.getPartitionsPerTopic()));

  }

  /**
   * Send in an order.created event and ensure the expected outbound events are emitted.
   */
  @Test
  public void testOrderDispatchFlow() throws Exception {
    OrderCreated orderCreated = TestEventData.createOrderCreatedPayload(randomUUID(), "my-item");
    sendMessage(ORDER_CREATED_TOPIC, randomUUID().toString(), orderCreated);

    await().atMost(3, TimeUnit.SECONDS).pollDelay(100, TimeUnit.MILLISECONDS)
        .until(testListener.dispatchPreparingCounter::get, equalTo(1));
    await().atMost(1, TimeUnit.SECONDS).pollDelay(100, TimeUnit.MILLISECONDS)
        .until(testListener.orderDispatchedCounter::get, equalTo(1));
    await().atMost(1, TimeUnit.SECONDS).pollDelay(100, TimeUnit.MILLISECONDS)
        .until(testListener.dispatchCompletedCounter::get, equalTo(1));
  }

  private void sendMessage(String topic, String key, Object data) throws Exception {
    kafkaTemplate.send(MessageBuilder
        .withPayload(data)
        .setHeader(KafkaHeaders.KEY, key)
        .setHeader(KafkaHeaders.TOPIC, topic)
        .build()).get();
  }

}
