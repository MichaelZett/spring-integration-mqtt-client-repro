package com.example.mqttrepro;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import com.hivemq.client.mqtt.MqttClientBuilder;
import com.hivemq.client.mqtt.MqttClientConfig;
import com.hivemq.client.mqtt.MqttClientState;
import com.hivemq.client.mqtt.MqttGlobalPublishFilter;
import com.hivemq.client.mqtt.datatypes.MqttQos;
import com.hivemq.client.mqtt.mqtt3.Mqtt3AsyncClient;
import com.hivemq.client.mqtt.mqtt3.Mqtt3BlockingClient;
import com.hivemq.client.mqtt.mqtt3.Mqtt3Client;
import com.hivemq.client.mqtt.mqtt3.Mqtt3ClientConfig;
import com.hivemq.client.mqtt.mqtt3.Mqtt3RxClient;
import com.hivemq.client.mqtt.mqtt3.message.connect.Mqtt3Connect;
import com.hivemq.client.mqtt.mqtt3.message.subscribe.Mqtt3Subscribe;
import com.hivemq.client.mqtt.mqtt3.message.subscribe.suback.Mqtt3SubAck;
import com.hivemq.client.mqtt.mqtt3.message.unsubscribe.Mqtt3Unsubscribe;
import io.netty.handler.codec.mqtt.MqttMessageType;
import io.reactivex.Flowable;
import java.net.ServerSocket;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;
import org.apache.activemq.artemis.core.config.impl.ConfigurationImpl;
import org.apache.activemq.artemis.core.protocol.mqtt.MQTTInterceptor;
import org.apache.activemq.artemis.core.server.embedded.EmbeddedActiveMQ;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.slf4j.LoggerFactory;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;
import org.springframework.context.annotation.Configuration;
import org.springframework.integration.channel.QueueChannel;
import org.springframework.integration.config.EnableIntegration;
import org.springframework.integration.mqtt.client.core.ClientManager;
import org.springframework.integration.mqtt.client.core.Mqtt3ClientManager;
import org.springframework.integration.mqtt.client.inbound.Mqtt3MessageDrivenChannelAdapter;

/**
 * Each test uses the stock spring-integration-mqtt-client classes against an embedded Artemis MQTT broker
 * and asserts the behaviour we expected (and had with the Paho based module). Tests 1 to 5 fail with 7.2.0;
 * with 7.2.1 only the client manager tests (3, 4 and 6) still fail. Test 6 uses a client manager subclass whose
 * start() does not call super.start(). Test 7 (GH-11979) passes with 7.2.0 and 7.2.1 and fails with PR #11977.
 * Test 8 (ERROR log on shutdown with a clean session) and test 9 (no subscription after a restart following that
 * failed UNSUBSCRIBE) fail with 7.2.0, 7.2.1 and PR #11977.
 * See README.md for the results with PR #11977.
 */
class Mqtt3ClientReproTest {

  private static final String TOPIC = "repro/in";
  private static final Duration TIMEOUT = Duration.ofSeconds(10);

  @TempDir
  Path directory;

  private final List<AutoCloseable> resources = new ArrayList<>();
  private EmbeddedActiveMQ broker;
  private int port;

  @AfterEach
  void tearDown() throws Exception {
    for (AutoCloseable resource : resources.reversed()) {
      try {
        resource.close();
      } catch (Exception ignored) {
        // best effort cleanup
      }
    }
    if (broker != null) {
      broker.stop();
    }
  }

  /** 1. With cleanSession=false, stop() should keep the broker subscription (Paho: consumerCloseAction). */
  @Test
  void stopKeepsSubscriptionOfPersistentSession() throws Exception {
    startBroker();
    Fixture fixture = fixture("repro-1", false);
    fixture.awaitSubscribed();

    fixture.adapter.stop();
    // 7.2.0 unsubscribes asynchronously; 7.2.1 keeps the subscription, so there is no state change to wait for.
    Thread.sleep(500);
    publish("published-while-stopped");
    fixture.adapter.start();

    assertThat(fixture.output.receive(TIMEOUT.toMillis()))
        .as("QoS 1 message published while the adapter was stopped (persistent session)")
        .isNotNull();
  }

  /** 2. stop() then start() before the UNSUBACK arrives leaves the adapter running without a subscription. */
  @Test
  @SuppressWarnings("unchecked")
  void quickRestartAfterStopSubscribesAgain() {
    Mqtt3Client client = mock(Mqtt3Client.class);
    Mqtt3AsyncClient async = mock(Mqtt3AsyncClient.class);
    Mqtt3RxClient rx = mock(Mqtt3RxClient.class);
    ClientManager<Mqtt3Client> manager = mock(ClientManager.class);
    when(manager.getClient()).thenReturn(client);
    when(client.getState()).thenReturn(MqttClientState.CONNECTED);
    when(client.toAsync()).thenReturn(async);
    // Since 7.2.1 the adapter subscribes to the remaining publishes in onInit().
    when(client.toRx()).thenReturn(rx);
    when(rx.publishes(any(MqttGlobalPublishFilter.class), anyBoolean())).thenReturn(Flowable.never());
    when(async.subscribe(any(Mqtt3Subscribe.class), any(Consumer.class), anyBoolean()))
        .thenReturn(CompletableFuture.completedFuture(mock(Mqtt3SubAck.class)));
    CompletableFuture<Void> unsubAck = new CompletableFuture<>();
    when(async.unsubscribe(any(Mqtt3Unsubscribe.class))).thenReturn(unsubAck);
    ObservableAdapter adapter = new ObservableAdapter(manager, TOPIC);
    adapter.setAutoStartup(false);
    adapter.setOutputChannel(new QueueChannel());
    context(adapter);

    adapter.start();
    adapter.stop();
    adapter.start();
    unsubAck.complete(null);

    assertThat(adapter.isRunning()).isTrue();
    assertThat(adapter.subscribed()).as("running adapter has a subscription").isTrue();
    verify(async, times(2)).subscribe(any(Mqtt3Subscribe.class), any(Consumer.class), anyBoolean());
  }

  /** 3. start() connects with toBlocking(): without a broker it blocks the caller (the context refresh). */
  @Test
  void startDoesNotBlockWhileBrokerIsUnavailable() throws Exception {
    Mqtt3ClientManager manager = new Mqtt3ClientManager(config("repro-3", unusedPort()));
    manager.setApplicationEventPublisher(event -> { });
    manager.afterPropertiesSet();
    resources.add(() -> manager.getClient().toAsync().disconnect());
    ExecutorService executor = Executors.newSingleThreadExecutor(Thread.ofPlatform().daemon().factory());
    resources.add(executor::shutdownNow);

    Future<?> started = executor.submit(manager::start);

    try {
      started.get(3, TimeUnit.SECONDS);
    } catch (TimeoutException e) {
      throw new AssertionError("Mqtt3ClientManager.start() still blocked after 3 s without a broker", e);
    }
  }

  /** 4. isRunning() == isConnected(): while reconnecting, closing the context skips stop(); reconnect goes on. */
  @Test
  void closingContextEndsAutomaticReconnect() throws Exception {
    startBroker();
    Mqtt3ClientManager manager = new Mqtt3ClientManager(config("repro-4", port));
    AnnotationConfigApplicationContext context = context(manager);
    await().atMost(TIMEOUT).until(manager::isConnected);

    broker.stop();
    broker = null;
    await().atMost(TIMEOUT).until(() -> !manager.isConnected());
    context.close();
    Thread.sleep(2000);

    assertThat(manager.getClient().getState())
        .as("client state after the application context was closed")
        .isEqualTo(MqttClientState.DISCONNECTED);
  }

  /**
   * 5. With cleanSession=false the broker sends queued QoS 1 messages right after CONNACK, before the adapter
   * subscribes. The HiveMQ client drops them ("No publish flow registered"). Starting the adapter after the
   * connection makes this deterministic; with auto-startup it is a race (18 of 25 runs lost the message).
   */
  @Test
  void persistentSessionDeliversMessagesQueuedWhileOffline() throws Exception {
    startBroker();
    Mqtt3BlockingClient previous = Mqtt3Client.builder().identifier("repro-5")
        .serverHost("127.0.0.1").serverPort(port).buildBlocking();
    previous.connectWith().cleanSession(false).send();
    previous.subscribeWith().topicFilter(TOPIC).qos(MqttQos.AT_LEAST_ONCE).send();
    previous.disconnect();
    publish("queued-while-offline");

    Fixture fixture = fixture("repro-5", false, false);
    await().atMost(TIMEOUT).until(fixture.adapter::isConnected);
    Thread.sleep(500);
    fixture.adapter.start();

    assertThat(fixture.output.receive(TIMEOUT.toMillis()))
        .as("QoS 1 message queued by the broker for the persistent session")
        .isNotNull();
  }

  /** 6. Subclass whose start() connects asynchronously without super.start() (concern raised on #11977). */
  @Test
  void customStartWithoutSuperKeepsConnectionAndStopsOnClose() throws Exception {
    startBroker();
    AsyncStartManager manager = new AsyncStartManager(config("repro-6", port));
    AnnotationConfigApplicationContext context = context(manager);
    await().atMost(TIMEOUT).until(manager::isConnected);
    Thread.sleep(1000);
    assertThat(manager.getClient().getState()).as("custom start keeps the connection")
        .isEqualTo(MqttClientState.CONNECTED);
    assertThat(manager.isRunning()).isTrue();

    broker.stop();
    broker = null;
    await().atMost(TIMEOUT).until(() -> !manager.isConnected());
    context.close();
    Thread.sleep(2000);

    assertThat(manager.getClient().getState())
        .as("client state after the application context was closed")
        .isEqualTo(MqttClientState.DISCONNECTED);
  }

  /**
   * 7. start() right after a reconnect attempt that failed after stop() (GH-11979). A listener appended after the
   * listener of the manager holds the HiveMQ event loop after the manager has decided on the reconnect and before
   * HiveMQ sets the new state; start() runs in that window.
   */
  @Test
  void startRightAfterFailedReconnectAttemptConnects() throws Exception {
    startBroker();
    AtomicBoolean hold = new AtomicBoolean();
    CountDownLatch inWindow = new CountDownLatch(1);
    CountDownLatch release = new CountDownLatch(1);
    HoldingManager manager = new HoldingManager(config("repro-7", port, Duration.ofSeconds(1)), () -> {
      if (hold.compareAndSet(true, false)) {
        inWindow.countDown();
        try {
          release.await(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        } catch (InterruptedException e) {
          Thread.currentThread().interrupt();
        }
      }
    });
    context(manager);
    Mqtt3Client client = manager.getClient();
    await().atMost(TIMEOUT).until(() -> client.getState() == MqttClientState.CONNECTED);

    int brokerPort = port;
    broker.stop();
    broker = null;
    await().atMost(TIMEOUT).until(() -> client.getState() == MqttClientState.DISCONNECTED_RECONNECT);
    manager.stop();
    hold.set(true);
    assertThat(inWindow.await(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS))
        .as("reconnect attempt that failed after stop()").isTrue();
    ExecutorService executor = Executors.newSingleThreadExecutor(Thread.ofPlatform().daemon().factory());
    resources.add(executor::shutdownNow);
    try {
      executor.submit(manager::start).get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
    } finally {
      release.countDown();
    }

    startBroker(brokerPort);
    // Long enough for a pending reconnect (delay 1 s) to connect.
    Thread.sleep(5000);

    assertThat(client.getState())
        .as("client of the client manager started right after the failed reconnect attempt")
        .isEqualTo(MqttClientState.CONNECTED);
  }

  /**
   * 8. With cleanSession=true, closing the context logs an ERROR: doStop() unsubscribes asynchronously and the
   * client manager disconnects before the UNSUBACK arrives. A broker interceptor delays the UNSUBACK by 500 ms, so
   * it always arrives after the disconnect; without it, the result depends on the timing of the machine.
   */
  @Test
  void closingContextDoesNotLogUnsubscribeError() throws Exception {
    startBroker();
    delayUnsubAck();
    Mqtt3ClientManager manager = new Mqtt3ClientManager(config("repro-8", port));
    ObservableAdapter adapter = new ObservableAdapter(manager, TOPIC);
    adapter.setOutputChannel(new QueueChannel());
    AnnotationConfigApplicationContext context = context(manager, adapter);
    await().atMost(TIMEOUT).until(adapter::subscribed);
    ListAppender<ILoggingEvent> log = new ListAppender<>();
    log.start();
    Logger root = (Logger) LoggerFactory.getLogger(org.slf4j.Logger.ROOT_LOGGER_NAME);
    root.addAppender(log);
    resources.add(() -> root.detachAppender(log));

    context.close();
    // The failed UNSUBSCRIBE is reported asynchronously after the disconnect.
    Thread.sleep(1000);

    assertThat(log.list)
        .filteredOn(event -> event.getLevel() == Level.ERROR)
        .extracting(ILoggingEvent::getFormattedMessage)
        .as("ERROR log while closing the context")
        .noneMatch(message -> message.startsWith("Error unsubscribing"));
  }

  /**
   * 9. Same failed UNSUBSCRIBE as in 8, then the context is started again: the adapter keeps isSubscribed set,
   * although the clean session and its subscriptions are gone, so it does not subscribe again and receives nothing.
   */
  @Test
  void restartAfterUnsubscribeFailedOnStopSubscribesAgain() throws Exception {
    startBroker();
    delayUnsubAck();
    Mqtt3ClientManager manager = new Mqtt3ClientManager(config("repro-9", port));
    ObservableAdapter adapter = new ObservableAdapter(manager, TOPIC);
    QueueChannel output = new QueueChannel();
    adapter.setOutputChannel(output);
    AnnotationConfigApplicationContext context = context(manager, adapter);
    await().atMost(TIMEOUT).until(adapter::subscribed);

    context.stop();
    // The failed UNSUBSCRIBE is reported asynchronously after the disconnect.
    Thread.sleep(1000);
    context.start();
    await().atMost(TIMEOUT).until(manager::isConnected);
    // A SUBSCRIBE after the restart is acknowledged without the UNSUBACK delay.
    Thread.sleep(1000);
    publish("published-after-restart");

    assertThat(output.receive(TIMEOUT.toMillis()))
        .as("QoS 1 message published after the context was started again")
        .isNotNull();
  }

  /**
   * 10. Same window as in 7, but the broker stays down: closing the context afterwards has to return. If the manager
   * connects the client with a blocking connect while holding its lock, stop() waits for that lock until the broker
   * is back.
   */
  @Test
  void closingContextAfterStartRightAfterFailedReconnectAttemptReturns() throws Exception {
    startBroker();
    AtomicBoolean hold = new AtomicBoolean();
    CountDownLatch inWindow = new CountDownLatch(1);
    CountDownLatch release = new CountDownLatch(1);
    HoldingManager manager = new HoldingManager(config("repro-10", port, Duration.ofSeconds(1)), () -> {
      if (hold.compareAndSet(true, false)) {
        inWindow.countDown();
        try {
          release.await(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        } catch (InterruptedException e) {
          Thread.currentThread().interrupt();
        }
      }
    });
    AnnotationConfigApplicationContext context = context(manager);
    Mqtt3Client client = manager.getClient();
    await().atMost(TIMEOUT).until(() -> client.getState() == MqttClientState.CONNECTED);

    int brokerPort = port;
    broker.stop();
    broker = null;
    await().atMost(TIMEOUT).until(() -> client.getState() == MqttClientState.DISCONNECTED_RECONNECT);
    manager.stop();
    hold.set(true);
    assertThat(inWindow.await(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS))
        .as("reconnect attempt that failed after stop()").isTrue();
    ExecutorService executor = Executors.newSingleThreadExecutor(Thread.ofPlatform().daemon().factory());
    resources.add(executor::shutdownNow);
    try {
      executor.submit(manager::start).get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
    } finally {
      release.countDown();
    }
    // The broker stays down: long enough for the manager to connect the client again.
    Thread.sleep(2000);

    Future<?> close = executor.submit(context::close);
    try {
      assertThat(returnsWithin(close, Duration.ofSeconds(5)))
          .as("context.close() while the broker is down, after start() in the window of test 7")
          .isTrue();
    } finally {
      if (!close.isDone()) {
        // Releases a blocked connect, so the context can be closed.
        startBroker(brokerPort);
        close.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
      }
    }
  }

  private static boolean returnsWithin(Future<?> future, Duration timeout) throws Exception {
    try {
      future.get(timeout.toMillis(), TimeUnit.MILLISECONDS);
      return true;
    } catch (TimeoutException e) {
      return false;
    }
  }

  /** Delays every UNSUBACK of the broker by 500 ms, so it arrives after the client manager has disconnected. */
  private void delayUnsubAck() {
    broker.getActiveMQServer().getRemotingService().addOutgoingInterceptor((MQTTInterceptor) (packet, connection) -> {
      if (packet.fixedHeader().messageType() == MqttMessageType.UNSUBACK) {
        try {
          Thread.sleep(500);
        } catch (InterruptedException e) {
          Thread.currentThread().interrupt();
        }
      }
      return true;
    });
  }

  /** Appends a disconnected listener that runs after the listener of the client manager. */
  static final class HoldingManager extends Mqtt3ClientManager {

    private final Runnable afterManagerListener;

    HoldingManager(Mqtt3ClientConfig config, Runnable afterManagerListener) {
      super(config);
      this.afterManagerListener = afterManagerListener;
    }

    @Override
    protected MqttClientBuilder createBaseClientBuilder(MqttClientConfig inputConfig) {
      return super.createBaseClientBuilder(inputConfig)
          .addDisconnectedListener(disconnectedContext -> afterManagerListener.run());
    }
  }

  static final class AsyncStartManager extends Mqtt3ClientManager {

    AsyncStartManager(Mqtt3ClientConfig config) {
      super(config);
    }

    @Override
    public void start() {
      getClient().toAsync().connect();
    }
  }

  private Fixture fixture(String clientId, boolean cleanSession) {
    return fixture(clientId, cleanSession, true);
  }

  private Fixture fixture(String clientId, boolean cleanSession, boolean autoStartup) {
    Mqtt3ClientManager manager = new Mqtt3ClientManager(config(clientId, port));
    manager.setMqttConnect(Mqtt3Connect.builder().cleanSession(cleanSession).build());
    ObservableAdapter adapter = new ObservableAdapter(manager, TOPIC);
    adapter.setAutoStartup(autoStartup);
    QueueChannel output = new QueueChannel();
    adapter.setOutputChannel(output);
    context(manager, adapter);
    return new Fixture(adapter, output);
  }

  @SuppressWarnings("unchecked")
  private AnnotationConfigApplicationContext context(Object... beans) {
    AnnotationConfigApplicationContext context = new AnnotationConfigApplicationContext();
    context.register(IntegrationConfiguration.class);
    for (int i = 0; i < beans.length; i++) {
      Object bean = beans[i];
      context.registerBean("bean" + i, (Class<Object>) bean.getClass(), () -> bean);
    }
    context.refresh();
    resources.add(context);
    return context;
  }

  private static Mqtt3ClientConfig config(String clientId, int port) {
    return Mqtt3Client.builder().identifier(clientId).serverHost("127.0.0.1").serverPort(port)
        .automaticReconnectWithDefaultConfig().build().getConfig();
  }

  private static Mqtt3ClientConfig config(String clientId, int port, Duration reconnectDelay) {
    return Mqtt3Client.builder().identifier(clientId).serverHost("127.0.0.1").serverPort(port)
        .automaticReconnect()
        .initialDelay(reconnectDelay.toMillis(), TimeUnit.MILLISECONDS)
        .maxDelay(reconnectDelay.toMillis(), TimeUnit.MILLISECONDS)
        .applyAutomaticReconnect()
        .build().getConfig();
  }

  private void publish(String payload) {
    Mqtt3BlockingClient publisher = Mqtt3Client.builder().identifier("publisher-" + UUID.randomUUID())
        .serverHost("127.0.0.1").serverPort(port).buildBlocking();
    publisher.connect();
    publisher.publishWith().topic(TOPIC).qos(MqttQos.AT_LEAST_ONCE)
        .payload(payload.getBytes(StandardCharsets.UTF_8)).send();
    publisher.disconnect();
  }

  private void startBroker() throws Exception {
    startBroker(0);
  }

  private void startBroker(int brokerPort) throws Exception {
    broker = new EmbeddedActiveMQ();
    broker.setConfiguration(new ConfigurationImpl().setPersistenceEnabled(false).setSecurityEnabled(false)
        .setBindingsDirectory(directory.resolve("bindings").toString())
        .setJournalDirectory(directory.resolve("journal").toString())
        .setPagingDirectory(directory.resolve("paging").toString())
        .setLargeMessagesDirectory(directory.resolve("large-messages").toString())
        .addAcceptorConfiguration("mqtt", "tcp://127.0.0.1:" + brokerPort + "?protocols=MQTT"));
    broker.start();
    port = broker.getActiveMQServer().getRemotingService().getAcceptor("mqtt").getActualPort();
  }

  private static int unusedPort() throws Exception {
    try (ServerSocket socket = new ServerSocket(0)) {
      return socket.getLocalPort();
    }
  }

  @Configuration
  @EnableIntegration
  static class IntegrationConfiguration {
  }

  /** Only exposes the subscription flag; no behaviour change. */
  static final class ObservableAdapter extends Mqtt3MessageDrivenChannelAdapter {

    ObservableAdapter(ClientManager<Mqtt3Client> manager, String... topics) {
      super(manager, topics);
    }

    boolean subscribed() {
      return isSubscribed.get();
    }
  }

  private record Fixture(ObservableAdapter adapter, QueueChannel output) {

    void awaitSubscribed() {
      await().atMost(TIMEOUT).until(adapter::subscribed);
    }
  }
}
