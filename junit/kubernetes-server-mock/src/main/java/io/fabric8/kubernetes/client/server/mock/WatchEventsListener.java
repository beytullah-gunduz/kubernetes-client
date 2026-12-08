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

import io.fabric8.kubernetes.api.model.GenericKubernetesResource;
import io.fabric8.kubernetes.api.model.WatchEvent;
import io.fabric8.kubernetes.client.Watcher;
import io.fabric8.kubernetes.client.utils.Serialization;
import io.fabric8.mockwebserver.Context;
import io.fabric8.mockwebserver.crud.AttributeSet;
import io.fabric8.mockwebserver.http.Response;
import io.fabric8.mockwebserver.http.WebSocket;
import io.fabric8.mockwebserver.http.WebSocketListener;
import io.fabric8.mockwebserver.internal.WebSocketMessage;
import org.slf4j.Logger;
import tools.jackson.core.JacksonException;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.List;
import java.util.Queue;
import java.util.Set;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;

class WatchEventsListener extends WebSocketListener {
  private final AtomicReference<WebSocket> webSocketRef = new AtomicReference<>();
  private final ScheduledExecutorService executor = Executors.newSingleThreadScheduledExecutor();
  private final AttributeSet attributeSet;
  private final Context context;
  private final Set<WatchEventsListener> watchEventListenerList;
  private final Logger logger;
  private final Consumer<WatchEventsListener> onOpenAction;

  private enum State {
    // Until onOpen has populated webSocketRef, outgoing events are buffered instead of
    // scheduled: a scheduled task would otherwise dereference a null webSocketRef and the
    // resulting NPE would be silently swallowed by the executor, dropping the event (#7867).
    PENDING,
    OPEN,
    // The watch is gone and the executor is shut down: nothing is scheduled any more.
    CLOSED
  }

  // Guards state, pendingMessages and every executor.schedule call, so that the
  // buffer-vs-drain handoff in onOpen (#7867) and the shutdown in terminate() are atomic
  // with respect to concurrent sendWebSocketResponse calls.
  private final Object sendLock = new Object();
  private State state = State.PENDING;
  private final Queue<WebSocketMessage> pendingMessages = new ArrayDeque<>();

  public WatchEventsListener(Context context, AttributeSet attributeSet, final Set<WatchEventsListener> watchEventListenerList,
      Logger logger, Consumer<WatchEventsListener> onOpenAction) {
    this.logger = logger;
    this.context = context;
    this.attributeSet = attributeSet;
    this.watchEventListenerList = watchEventListenerList;
    this.onOpenAction = onOpenAction;
  }

  public boolean attributeMatches(AttributeSet set) {
    return set.matches(attributeSet);
  }

  @Override
  public void onOpen(WebSocket webSocket, Response response) {
    webSocketRef.set(webSocket);
    final List<WebSocketMessage> buffered;
    synchronized (sendLock) {
      if (state == State.PENDING) {
        state = State.OPEN;
      }
      buffered = new ArrayList<>(pendingMessages);
      pendingMessages.clear();
    }
    // Run the initial-sync action first so the watcher observes the initial ADDED events
    // ahead of anything that was buffered during the open-race window.
    onOpenAction.accept(this);
    // Replay events that arrived before the WebSocket was available (#7867). Scheduling
    // them after the initial sync preserves the ADDED-before-MODIFIED ordering on the
    // single-threaded executor.
    synchronized (sendLock) {
      buffered.forEach(this::scheduleSend);
    }
  }

  @Override
  public void onClosing(WebSocket webSocket, int code, String reason) {
    // Queue the close behind any pending sends so events scheduled before the
    // client-initiated WebSocket close are not lost when the Vert.x event loop
    // processes the close ahead of the executor draining its queue (#7857).
    synchronized (sendLock) {
      if (state != State.CLOSED) {
        executor.schedule(() -> closeSocket(code, reason), 0L, TimeUnit.SECONDS);
      }
    }
  }

  @Override
  public void onClosed(WebSocket webSocket, int code, String reason) {
    try {
      closeSocket(code, reason);
    } finally {
      terminate();
    }
  }

  @Override
  public void onFailure(WebSocket webSocket, Throwable t, Response response) {
    // Abnormal termination: transport is already broken, so deliberately do NOT
    // route the close through the executor (see onClosing). Any queued events
    // could not be delivered anyway.
    try {
      webSocket.close(1000, t.getMessage());
    } finally {
      terminate();
    }
  }

  private void closeSocket(int code, String reason) {
    final WebSocket ws = webSocketRef.get();
    if (ws != null) {
      ws.close(code, reason);
    }
  }

  // onClosed and onFailure are dispatched on the Vert.x event loop. Do NOT await the
  // executor's termination here: an in-flight send blocks in VertxMockWebSocket#awaitWrite
  // until its write Future completes, and that completion runs on this very event loop, so
  // awaiting would stall the loop, and every other connection it serves, until the write
  // timed out. shutdown() alone still lets already-queued sends (and the close queued by
  // onClosing, #7857) run.
  private void terminate() {
    synchronized (sendLock) {
      state = State.CLOSED;
      executor.shutdown();
    }
    watchEventListenerList.remove(this);
  }

  public void sendWebSocketResponse(String object, Watcher.Action action) {
    WebSocketMessage message = toWebSocketMessage(context,
        new WatchEvent(Serialization.unmarshal(object, GenericKubernetesResource.class), action.name()));
    synchronized (sendLock) {
      if (state == State.PENDING) {
        pendingMessages.add(message);
      } else {
        scheduleSend(message);
      }
    }
  }

  // Callers hold sendLock. A CLOSED listener can still be handed an event by the CRUD
  // dispatcher, which iterates a snapshot of the listeners: the event has no recipient.
  private void scheduleSend(WebSocketMessage message) {
    if (state == State.OPEN) {
      executor.schedule(() -> webSocketRef.get().send(message.getBody()), message.getDelay(), TimeUnit.SECONDS);
    }
  }

  private static WebSocketMessage toWebSocketMessage(Context context, Object content) {
    return toWebSocketMessage(context, content, true);
  }

  private static WebSocketMessage toWebSocketMessage(Context context, Object content, Boolean toBeRemoved) {
    return toWebSocketMessage(context, 0L, content, toBeRemoved);
  }

  private static WebSocketMessage toWebSocketMessage(Context context, Long delay, Object content, Boolean toBeRemoved) {
    if (content instanceof String) {
      return new WebSocketMessage(delay, (String) content, toBeRemoved);
    } else if (content instanceof WebSocketMessage) {
      return (WebSocketMessage) content;
    } else {
      try {
        return toWebSocketMessage(context, delay, context.getMapper().writeValueAsString(content), toBeRemoved);
      } catch (JacksonException e) {
        throw new IllegalArgumentException(e);
      }
    }
  }
}
