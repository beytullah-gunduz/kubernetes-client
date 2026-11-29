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
import io.fabric8.kubernetes.client.utils.Serialization;
import io.fabric8.mockwebserver.Context;
import io.fabric8.mockwebserver.crud.AttributeSet;
import io.fabric8.mockwebserver.vertx.VertxMockWebSocket;
import io.vertx.core.Future;
import io.vertx.core.Promise;
import io.vertx.core.Vertx;
import io.vertx.core.http.ServerWebSocket;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.slf4j.LoggerFactory;

import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArraySet;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.anyShort;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * Deterministic reproduction of a watch-close deadlock between
 * {@link WatchEventsListener#onClosed} and {@code VertxMockWebSocket#awaitWrite}.
 * <p>
 * Thread roles are the production ones:
 * <ul>
 * <li>{@code ServerWebSocketHandler} calls {@code onClosed} from the server websocket's
 * {@code endHandler}, i.e. ON the Vert.x event loop. {@code onClosed} then blocks that loop in
 * {@code executor.awaitTermination(1, MINUTES)}.</li>
 * <li>{@code WatchEventsListener} sends from its own single-thread executor, i.e. OFF any Vert.x
 * context, so {@code awaitWrite} takes its blocking branch and waits up to 30 s for the write
 * Future.</li>
 * <li>That write Future is completed by the connection's event loop, which is the loop
 * {@code onClosed} is blocking.</li>
 * </ul>
 * The only test double is the Vert.x {@link ServerWebSocket}: its write Future is completed on
 * the event loop, as Netty does. {@link VertxMockWebSocket} and {@link WatchEventsListener} are
 * the real classes.
 * <p>
 * The interleaving is forced with a latch, so no timing luck is involved: the loop is already
 * inside the close task when the executor starts the send.
 */
class WatchEventsListenerCloseDeadlockTest {

  @Test
  @Timeout(value = 90, unit = TimeUnit.SECONDS)
  void onClosedOnTheEventLoopDoesNotWaitForAPendingSend() throws Exception {
    final Vertx vertx = Vertx.vertx();
    try {
      // Created from a non-Vert.x thread, so this is an event-loop context.
      final io.vertx.core.Context loop = vertx.getOrCreateContext();

      final CountDownLatch writeStarted = new CountDownLatch(1);
      final ServerWebSocket serverWebSocket = mock(ServerWebSocket.class);
      when(serverWebSocket.writeTextMessage(anyString())).thenAnswer(invocation -> {
        final Promise<Void> written = Promise.promise();
        // As in Netty, the write is flushed and its Future completed on the connection's
        // event loop.
        loop.runOnContext(v -> written.complete());
        writeStarted.countDown();
        return written.future();
      });
      when(serverWebSocket.close(anyShort(), anyString())).thenReturn(Future.succeededFuture());
      final VertxMockWebSocket webSocket = new VertxMockWebSocket(null, serverWebSocket);

      final Set<WatchEventsListener> registry = new CopyOnWriteArraySet<>();
      final WatchEventsListener listener = new WatchEventsListener(
          new Context(Serialization.jsonMapper()), new AttributeSet(), registry,
          LoggerFactory.getLogger(WatchEventsListenerCloseDeadlockTest.class), l -> {
          });
      registry.add(listener);
      listener.onOpen(webSocket, null);

      // The client closes the watch: the loop dispatches onClosed. It waits for the executor
      // to start the queued send first, so the send is in flight before the loop blocks.
      final CompletableFuture<Long> onClosedMillis = new CompletableFuture<>();
      loop.runOnContext(v -> {
        try {
          if (!writeStarted.await(10, TimeUnit.SECONDS)) {
            onClosedMillis.completeExceptionally(new AssertionError("the send never started"));
            return;
          }
          final long start = System.nanoTime();
          listener.onClosed(webSocket, 1000, "client closed the watch");
          onClosedMillis.complete(TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start));
        } catch (Throwable t) {
          onClosedMillis.completeExceptionally(t);
        }
      });

      // A watch event is queued for the listener while that close is being dispatched.
      listener.sendWebSocketResponse(
          "{\"apiVersion\":\"v1\",\"kind\":\"Pod\",\"metadata\":{\"name\":\"pod-1\",\"namespace\":\"default\"}}",
          Watcher.Action.ADDED);

      final long millis = onClosedMillis.get(80, TimeUnit.SECONDS);
      assertThat(millis)
          .as("onClosed blocked the Vert.x event loop while a send waited for that same loop")
          .isLessThan(5_000L);
      assertThat(registry).doesNotContain(listener);
    } finally {
      vertx.close().toCompletionStage().toCompletableFuture().get(10, TimeUnit.SECONDS);
    }
  }
}
