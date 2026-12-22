# spring-integration-mqtt-client 7.2.x: reproducer

Minimal tests for issues we hit when migrating an MQTT 3.1.1 application from `spring-integration-mqtt` (Paho)
to the new `spring-integration-mqtt-client` module (HiveMQ client 1.4.2, Spring Boot 4.2.0).

Tests 1 to 5, 8 and 9 use the stock `Mqtt3ClientManager` / `Mqtt3MessageDrivenChannelAdapter`, test 6 a client manager
subclass with its own `start()`, tests 7 and 10 a subclass that only appends a disconnected listener to control the
timing.
All tests run against an embedded Apache Artemis broker with the MQTT acceptor. Each test asserts the expected
behaviour, so a failing test shows an open issue. Reported as
[GH-11980](https://github.com/spring-projects/spring-integration/issues/11980); test 7 belongs to
[GH-11979](https://github.com/spring-projects/spring-integration/issues/11979) and test 10 to an intermediate state of #11977, tests 8 and 9 to
[GH-12037](https://github.com/spring-projects/spring-integration/issues/12037).

```
mvn test                                        # 7.2.1
mvn test -Dspring-integration.version=7.2.0     # 7.2.0
```

| # | Test | 7.2.0 | 7.2.1 | 7.2.1 + [#11977](https://github.com/spring-projects/spring-integration/pull/11977) | 7.2.1 + [#11977](https://github.com/spring-projects/spring-integration/pull/11977) + [#12044](https://github.com/spring-projects/spring-integration/pull/12044) | Fixed by |
|---|---|---|---|---|---|---|
| 1 | `stopKeepsSubscriptionOfPersistentSession` | fails | passes | passes | passes | [GH-11856](https://github.com/spring-projects/spring-integration/issues/11856) |
| 2 | `quickRestartAfterStopSubscribesAgain` | fails | passes | passes | passes | [#11732](https://github.com/spring-projects/spring-integration/pull/11732) |
| 3 | `startDoesNotBlockWhileBrokerIsUnavailable` | fails | fails | fails | passes | [#12044](https://github.com/spring-projects/spring-integration/pull/12044) (open) |
| 4 | `closingContextEndsAutomaticReconnect` | fails | fails | passes | passes | [#11977](https://github.com/spring-projects/spring-integration/pull/11977) (open) |
| 5 | `persistentSessionDeliversMessagesQueuedWhileOffline` | fails | passes | passes | passes | [GH-11856](https://github.com/spring-projects/spring-integration/issues/11856) |
| 6 | `customStartWithoutSuperKeepsConnectionAndStopsOnClose` | fails | fails | passes | passes | [#11977](https://github.com/spring-projects/spring-integration/pull/11977) (open) |
| 7 | `startRightAfterFailedReconnectAttemptConnects` | passes | passes | fails | fails | not fixed: known limitation documented in [#11977](https://github.com/spring-projects/spring-integration/pull/11977), see [GH-11979](https://github.com/spring-projects/spring-integration/issues/11979) |
| 8 | `closingContextDoesNotLogUnsubscribeError` | fails | fails | passes | passes | [#12038](https://github.com/spring-projects/spring-integration/pull/12038) (merged), [GH-12037](https://github.com/spring-projects/spring-integration/issues/12037) |
| 9 | `restartAfterUnsubscribeFailedOnStopSubscribesAgain` | fails | fails | passes | passes | [#12038](https://github.com/spring-projects/spring-integration/pull/12038) (merged), [GH-12037](https://github.com/spring-projects/spring-integration/issues/12037) |
| 10 | `closingContextAfterStartRightAfterFailedReconnectAttemptReturns` | passes | passes | passes | passes | regression of an intermediate state of #11977 (`1fc5bd3`), gone since `ec9e31c` |

The column for #11977 was run against commit `ec9e31c`, which is rebased on `main` and therefore contains #12038.
The column for #12044 was run against commit `4716e7ec5b`, which is based on `ec9e31c`. The client manager classes
changed by the PRs (`AbstractMqttClientManager`, `Mqtt3ClientManager`, `Mqtt5ClientManager`) and the two adapters
changed by #12038 (`Mqtt3MessageDrivenChannelAdapter`, `Mqtt5MessageDrivenChannelAdapter`) were copied into
`src/main/java` of a copy of this project, so they replace the classes of the 7.2.1 jar. Each column was run twice
with the same result.

Earlier commits of #11977 (without #12038, so tests 8 and 9 failed) differed in tests 7 and 10: test 7 failed with
`eafd4c7` and `5dd4790` and passed with `1fc5bd3`, which connected the client in the background; test 10 passed with
`5dd4790` and failed with `1fc5bd3`. `ec9e31c` removed the background connect again and documents the window of
test 7 as a known limitation.

Details (1, 2 and 5 describe the behaviour of 7.2.0):

1. `stopKeepsSubscriptionOfPersistentSession`: with `cleanSession(false)`, `doStop()` always unsubscribes, so
   QoS 1 messages published while the adapter is stopped are lost. The Paho adapter keeps the subscription
   (`consumerCloseAction`, default `UNSUBSCRIBE_CLEAN`).
2. `quickRestartAfterStopSubscribesAgain` (mocked client): `stop()` followed by `start()` before the UNSUBACK
   arrives does not subscribe again; the late UNSUBACK then clears `isSubscribed`. The adapter is running without a
   subscription.
3. `startDoesNotBlockWhileBrokerIsUnavailable`: `Mqtt3ClientManager.start()` uses `toBlocking().connect()`. With
   automatic reconnect and no broker it blocks the caller (the application context refresh). #12044 connects
   asynchronously and waits only for the result of the first connection attempt; the automatic reconnect goes on in
   the background.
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
7. `startRightAfterFailedReconnectAttemptConnects`: `stop()` while the client waits for a reconnect, then
   `start()` right after the next reconnect attempt has failed. HiveMQ runs the disconnected listeners before it
   sets the new state, so a listener appended after the one of the manager holds the event loop at that point:
   the manager has already cancelled the reconnect, but the client is still `CONNECTING_RECONNECT`. `start()` runs
   in this window and skips the connect, then HiveMQ sets `DISCONNECTED`, and the started manager stays
   disconnected after the broker is back. With 7.2.0 and 7.2.1 `stop()` does not cancel the reconnect, so the
   client connects again (the cause of 4); the window only exists since #11977 cancels it. Failed consistently with
   `5dd4790` (3 of 3 runs); `1fc5bd3` connected the client once it was `DISCONNECTED` and passed (3 of 3 runs), but
   caused test 10. Since `ec9e31c` the PR no longer handles this window and documents it as a known limitation, so
   the test fails again.
8. `closingContextDoesNotLogUnsubscribeError`: with `cleanSession(true)`, closing the context logs
   `ERROR Error unsubscribing from [...]` (`MqttSessionExpiredException: Session expired as connection was closed`).
   `doStop()` sends the UNSUBSCRIBE asynchronously and the client manager, stopped right afterwards in its lower
   phase, disconnects before the UNSUBACK arrives. Nothing is lost (a clean session drops its subscriptions anyway),
   but a shutdown logs an ERROR with a stack trace. Whether the UNSUBACK is processed before the disconnect is a race
   that depends on how fast the shutdown runs: in a warmed-up JVM (as in a long running application) the ERROR also
   appeared against a local broker, in a freshly started one it did not, and the same test failed in one directory
   and passed in another. The test therefore delays the UNSUBACK by 500 ms with a broker interceptor, which makes it
   fail consistently (with 7.2.0, 7.2.1 and #11977). Reported as GH-12037; with the fix of #12038 an unsubscribe
   that fails because the session has ended counts as done and is logged at DEBUG, and tests 8 and 9 pass.
9. `restartAfterUnsubscribeFailedOnStopSubscribesAgain`: the same failed UNSUBSCRIBE as in 8, caused by
   `context.stop()`, then `context.start()`. On the failed unsubscribe the adapter sets `isSubscribed` back to
   `true`, although the clean session and its subscriptions ended with the connection. `doStart()` therefore does
   not subscribe again, and the running adapter receives nothing. Without the UNSUBACK delay the same test passes,
   because the UNSUBACK arrives before the disconnect.
10. `closingContextAfterStartRightAfterFailedReconnectAttemptReturns`: the same window as in 7, but the broker stays
    down. Since `1fc5bd3`, the manager connects the client once it is `DISCONNECTED`, from a thread of the common pool
    and with the blocking connect of the stock `start()`, while it holds its `lock`. The connect returns only when the
    client is connected, and `stop()` waits for the same lock before it can request the stop: `stop()`, and with it
    `context.close()`, block until the broker is reachable again (thread dump: the pool thread in
    `toBlocking().connect()` via `connectIfStartedWhileCancellingReconnect()`, the closing thread in
    `Mqtt3ClientManager.stop()` parked on the `ReentrantLock`). The test closes the context 2 s after `start()` and
    expects it to return within 5 s; afterwards it starts the broker again, so the blocked close completes. Passes
    with 7.2.0, 7.2.1 and `5dd4790`, fails with `1fc5bd3` (3 of 3 runs each). Passes again since `ec9e31c`, which
    no longer connects in the background.

Expected: behaviour comparable to the Paho based adapter.
