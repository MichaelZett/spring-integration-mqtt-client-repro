# spring-integration-mqtt-client 7.2.x: reproducer

Minimal tests for issues we hit when migrating an MQTT 3.1.1 application from `spring-integration-mqtt` (Paho)
to the new `spring-integration-mqtt-client` module (HiveMQ client 1.4.2, Spring Boot 4.2.0).

All tests use the stock `Mqtt3ClientManager` / `Mqtt3MessageDrivenChannelAdapter` and an embedded
Apache Artemis broker with the MQTT acceptor. Each test asserts the expected behaviour, so a failing test shows an
open issue. Reported as [GH-11980](https://github.com/spring-projects/spring-integration/issues/11980).

```
mvn test                                        # 7.2.1
mvn test -Dspring-integration.version=7.2.0     # 7.2.0
```

| # | Test | 7.2.0 | 7.2.1 | Fixed by |
|---|---|---|---|---|
| 1 | `stopKeepsSubscriptionOfPersistentSession` | fails | passes | [GH-11856](https://github.com/spring-projects/spring-integration/issues/11856) |
| 2 | `quickRestartAfterStopSubscribesAgain` | fails | passes | [#11732](https://github.com/spring-projects/spring-integration/pull/11732) |
| 3 | `startDoesNotBlockWhileBrokerIsUnavailable` | fails | fails | |
| 4 | `closingContextEndsAutomaticReconnect` | fails | fails | |
| 5 | `persistentSessionDeliversMessagesQueuedWhileOffline` | fails | passes | [GH-11856](https://github.com/spring-projects/spring-integration/issues/11856) |

Details (1, 2 and 5 describe the behaviour of 7.2.0):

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
