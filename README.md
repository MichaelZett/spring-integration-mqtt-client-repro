# spring-integration-mqtt-client 7.2.0: reproducer

Minimal tests for issues we hit when migrating an MQTT 3.1.1 application from `spring-integration-mqtt` (Paho)
to the new `spring-integration-mqtt-client` module (HiveMQ client 1.4.2, Spring Boot 4.2.0).

All tests use the stock `Mqtt3ClientManager` / `Mqtt3MessageDrivenChannelAdapter` and an embedded
Apache Artemis broker with the MQTT acceptor. Each test asserts the expected behaviour, so with 7.2.0 all five fail.

```
mvn test
```

1. `stopKeepsSubscriptionOfPersistentSession`: with `cleanSession(false)`, `doStop()` always unsubscribes, so
   QoS 1 messages published while the adapter is stopped are lost. The Paho adapter keeps the subscription
   (`consumerCloseAction`, default `UNSUBSCRIBE_CLEAN`).
2. `quickRestartAfterStopSubscribesAgain` (mocked client): `stop()` followed by `start()` before the UNSUBACK
   arrives does not subscribe again; the late UNSUBACK then clears `isSubscribed`. The adapter is running without a
   subscription.
3. `startDoesNotBlockWhileBrokerIsUnavailable`: `Mqtt3ClientManager.start()` uses `toBlocking().connect()`. With
   automatic reconnect and no broker it blocks the caller (the application context refresh).
4. `closingContextEndsAutomaticReconnect`: `isRunning()` returns `isConnected()`. While the client is
   reconnecting, closing the context skips `stop()` (and `stop()` only disconnects a connected client), so the
   client stays in `DISCONNECTED_RECONNECT`.
5. `persistentSessionDeliversMessagesQueuedWhileOffline`: with `cleanSession(false)` the broker delivers queued
   QoS 1 messages right after CONNACK. No publish flow is registered yet, so the HiveMQ client drops them
   (`WARN No publish flow registered`). The test starts the adapter after the connection to make this
   deterministic; with auto-startup it is a race (18 of 25 runs lost the message).

Expected: behaviour comparable to the Paho based adapter.
