# spring-integration-mqtt-client 7.2.x: reproducer

Minimal tests for issues we hit when migrating an MQTT 3.1.1 application from `spring-integration-mqtt` (Paho)
to the new `spring-integration-mqtt-client` module (HiveMQ client 1.4.2, Spring Boot 4.2.0).

Tests 1 to 5 use the stock `Mqtt3ClientManager` / `Mqtt3MessageDrivenChannelAdapter`, test 6 a client manager
subclass with its own `start()`. All tests run against an embedded Apache Artemis broker with the MQTT acceptor. Each test asserts the expected behaviour, so a failing test shows an
open issue. Reported as [GH-11980](https://github.com/spring-projects/spring-integration/issues/11980).

```
mvn test                                        # 7.2.1
mvn test -Dspring-integration.version=7.2.0     # 7.2.0
```

| # | Test | 7.2.0 | 7.2.1 | 7.2.1 + [#11977](https://github.com/spring-projects/spring-integration/pull/11977) | Fixed by |
|---|---|---|---|---|---|
| 1 | `stopKeepsSubscriptionOfPersistentSession` | fails | passes | passes | [GH-11856](https://github.com/spring-projects/spring-integration/issues/11856) |
| 2 | `quickRestartAfterStopSubscribesAgain` | fails | passes | passes | [#11732](https://github.com/spring-projects/spring-integration/pull/11732) |
| 3 | `startDoesNotBlockWhileBrokerIsUnavailable` | fails | fails | fails | |
| 4 | `closingContextEndsAutomaticReconnect` | fails | fails | passes | [#11977](https://github.com/spring-projects/spring-integration/pull/11977) (open) |
| 5 | `persistentSessionDeliversMessagesQueuedWhileOffline` | fails | passes | passes | [GH-11856](https://github.com/spring-projects/spring-integration/issues/11856) |
| 6 | `customStartWithoutSuperKeepsConnectionAndStopsOnClose` | fails | fails | passes | [#11977](https://github.com/spring-projects/spring-integration/pull/11977) (open) |

The column for #11977 was run against commit `eafd4c7`: the three client manager classes changed by the PR
(`AbstractMqttClientManager`, `Mqtt3ClientManager`, `Mqtt5ClientManager`) were copied into `src/main/java` of a
copy of this project, so they replace the classes of the 7.2.1 jar. In this module the PR changes nothing else
compared to 7.2.1.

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
6. `customStartWithoutSuperKeepsConnectionAndStopsOnClose`: a `Mqtt3ClientManager` subclass whose `start()` only
   calls `toAsync().connect()` (no `super.start()`). It has to stay connected, report `isRunning()`, and closing
   the context while it is reconnecting has to end the reconnect. With 7.2.0 and 7.2.1 the client keeps
   reconnecting after the context is closed (as in 4). An earlier state of #11977 disconnected such a client right
   after every connect, because only the stock `start()` set the running flag.

Expected: behaviour comparable to the Paho based adapter.
