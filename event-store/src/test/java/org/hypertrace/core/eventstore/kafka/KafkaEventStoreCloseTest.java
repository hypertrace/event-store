package org.hypertrace.core.eventstore.kafka;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.typesafe.config.ConfigFactory;
import java.util.Map;
import org.hypertrace.core.eventstore.EventStore;
import org.hypertrace.core.eventstore.EventStoreConfig;
import org.junit.jupiter.api.Test;

class KafkaEventStoreCloseTest {

  // The admin client names its thread after its client id, which init sets to
  // KafkaEventStore-<uuid>.
  private static final String ADMIN_THREAD = "kafka-admin-client-thread | KafkaEventStore-";

  @Test
  void closeStopsTheAdminClientThatInitStarted() throws Exception {
    long before = adminThreads();
    EventStore store = initialised();
    assertTrue(adminThreads() > before, "init did not start an admin client");

    store.close();

    assertEquals(before, adminThreads(), "close left the admin client running");
  }

  @Test
  void closeBeforeInitDoesNothing() {
    new KafkaEventStore().close();
  }

  @Test
  void closingTwiceDoesNothingTheSecondTime() {
    long before = adminThreads();
    EventStore store = initialised();
    store.close();
    store.close();
    assertEquals(before, adminThreads());
  }

  private static EventStore initialised() {
    EventStore store = new KafkaEventStore();
    // The admin client starts without a broker, so an address nothing listens on is enough.
    store.init(
        new EventStoreConfig(ConfigFactory.parseMap(Map.of("bootstrap.servers", "localhost:1"))));
    return store;
  }

  private static long adminThreads() {
    return Thread.getAllStackTraces().keySet().stream()
        .filter(t -> t.getName().startsWith(ADMIN_THREAD) && t.isAlive())
        .count();
  }
}
