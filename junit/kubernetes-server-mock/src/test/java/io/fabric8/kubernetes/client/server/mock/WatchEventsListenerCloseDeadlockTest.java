/*
 * Copyright (C) 2015 Red Hat, Inc.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *         http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package io.fabric8.kubernetes.client.server.mock;

import io.fabric8.kubernetes.client.Watcher;
import io.fabric8.kubernetes.client.server.mock.WatchEventsListenerFixtures.TerminationCallback;
import io.fabric8.mockwebserver.vertx.VertxMockWebSocket;
import io.vertx.core.Future;
import io.vertx.core.Promise;
import io.vertx.core.Vertx;
import io.vertx.core.http.ServerWebSocket;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArraySet;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static io.fabric8.kubernetes.client.server.mock.WatchEventsListenerFixtures.newListener;
import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.anyShort;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * Regression tests for a deadlock between the termination callbacks of {@link WatchEventsListener}
 * ({@code onClosed} and {@code onFailure}) and {@code VertxMockWebSocket#awaitWrite}.
 * <p>
 * Thread roles are the production ones:
 * <ul>
 * <li>{@code ServerWebSocketHandler} calls {@code onClosed} from the server websocket's
 * {@code endHandler} and {@code onFailure} from its {@code exceptionHandler}, i.e. ON the Vert.x
 * event loop. Both callbacks used to block that loop in
 * {@code executor.awaitTermination(1, MINUTES)}.</li>
 * <li>{@code WatchEventsListener} sends from its own single-thread executor, i.e. OFF any Vert.x
 * context, so {@code awaitWrite} takes its blocking branch and waits up to 30 s for the write
 * Future.</li>
 * <li>That write Future is completed by the connection's event loop, which is the loop the
 * callback was blocking. The loop, and every other connection it serves, stalled until the write
 * timed out.</li>
 * </ul>
 * The only test double is the Vert.x {@link ServerWebSocket}: its write Future is completed on
 * the event loop, as Netty does. {@link VertxMockWebSocket} and {@link WatchEventsListener} are
 * the real classes.
 * <p>
 * The interleaving is forced with latches, so no timing luck is involved: when the loop enters
 * the callback, one send is in flight and another is queued behind it.
 */
class WatchEventsListenerCloseDeadlockTest {

  private static final String POD_1 = "{\"apiVersion\":\"v1\",\"kind\":\"Pod\",\"metadata\":{\"name\":\"pod-1\",\"namespace\":\"default\"}}";
  private static final String POD_2 = "{\"apiVersion\":\"v1\",\"kind\":\"Pod\",\"metadata\":{\"name\":\"pod-2\",\"namespace\":\"default\"}}";

  private final CountDownLatch firstWriteStarted = new CountDownLatch(1);
  private final Set<WatchEventsListener> registry = new CopyOnWriteArraySet<>();
  private Vertx vertx;
  private io.vertx.core.Context loop;
  private ServerWebSocket serverWebSocket;
  private VertxMockWebSocket webSocket;
  private WatchEventsListener listener;

  @BeforeEach
  void setUp() {
    vertx = Vertx.vertx();
    // Created from a non-Vert.x thread, so this is an event-loop context.
    loop = vertx.getOrCreateContext();
    serverWebSocket = mock(ServerWebSocket.class);
    when(serverWebSocket.writeTextMessage(anyString())).thenAnswer(invocation -> {
      final Promise<Void> written = Promise.promise();
      // As in Netty, the write is flushed and its Future completed on the connection's event loop.
      loop.runOnContext(v -> written.complete());
      firstWriteStarted.countDown();
      return written.future();
    });
    when(serverWebSocket.close(anyShort(), anyString())).thenReturn(Future.succeededFuture());
    webSocket = new VertxMockWebSocket(null, serverWebSocket);
    listener = newListener(registry);
    registry.add(listener);
    listener.onOpen(webSocket, null);
  }

  @AfterEach
  void tearDown() throws Exception {
    // Shuts the listener's executor down even when the test failed before the callback ran, so
    // its non-daemon thread does not outlive the test. Idempotent otherwise.
    listener.onClosed(webSocket, 1000, "test cleanup");
    vertx.close().toCompletionStage().toCompletableFuture().get(5, TimeUnit.SECONDS);
  }

  @ParameterizedTest(name = "{0}")
  @EnumSource(TerminationCallback.class)
  @DisplayName("a termination callback dispatched on the Vert.x event loop neither waits for nor abandons the pending sends")
  @Timeout(value = 120, unit = TimeUnit.SECONDS)
  void terminationCallbackOnTheEventLoopDoesNotWaitForPendingSends(TerminationCallback callback) throws Exception {
    // The loop dispatches the callback once the first send is in flight and the second one is
    // queued behind it.
    final CountDownLatch secondEventQueued = new CountDownLatch(1);
    final CompletableFuture<Long> callbackMillis = new CompletableFuture<>();
    loop.runOnContext(v -> {
      try {
        if (!firstWriteStarted.await(10, TimeUnit.SECONDS) || !secondEventQueued.await(10, TimeUnit.SECONDS)) {
          callbackMillis.completeExceptionally(new AssertionError("the sends were never set up"));
          return;
        }
        final long start = System.nanoTime();
        callback.invoke(listener, webSocket);
        callbackMillis.complete(TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start));
      } catch (Throwable t) {
        callbackMillis.completeExceptionally(t);
      }
    });

    listener.sendWebSocketResponse(POD_1, Watcher.Action.ADDED);
    listener.sendWebSocketResponse(POD_2, Watcher.Action.ADDED);
    secondEventQueued.countDown();

    // Before the fix the callback returned after ~60 s (two 30 s write timeouts, capped by
    // awaitTermination), so wait long enough to report that as an assertion failure.
    assertThat(callbackMillis.get(90, TimeUnit.SECONDS))
        .as("%s blocked the Vert.x event loop while a send waited for that same loop", callback)
        .isLessThan(5_000L);
    assertThat(registry).doesNotContain(listener);
    // Not waiting for the executor must not mean abandoning it (e.g. shutdownNow()): the
    // in-flight send completes and the queued one still runs.
    verify(serverWebSocket, timeout(10_000).times(2)).writeTextMessage(anyString());
  }
}
