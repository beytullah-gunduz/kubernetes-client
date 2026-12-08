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

import io.fabric8.mockwebserver.Context;
import io.fabric8.mockwebserver.crud.AttributeSet;
import io.fabric8.mockwebserver.http.WebSocket;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.util.Set;
import java.util.function.Consumer;

final class WatchEventsListenerFixtures {

  private WatchEventsListenerFixtures() {
  }

  static WatchEventsListener newListener(Set<WatchEventsListener> registry) {
    return newListener(registry, l -> {
    });
  }

  static WatchEventsListener newListener(Set<WatchEventsListener> registry, Consumer<WatchEventsListener> onOpenAction) {
    return new WatchEventsListener(new Context(), new AttributeSet(), registry,
        LoggerFactory.getLogger(WatchEventsListener.class), onOpenAction);
  }

  /**
   * The two ways a watch ends, as {@code ServerWebSocketHandler} reports them: the socket's
   * {@code endHandler} calls {@code onClosed}, its {@code exceptionHandler} calls {@code onFailure}.
   */
  enum TerminationCallback {
    ON_CLOSED("onClosed") {
      @Override
      void invoke(WatchEventsListener listener, WebSocket webSocket) {
        listener.onClosed(webSocket, 1000, "client closed the watch");
      }
    },
    ON_FAILURE("onFailure") {
      @Override
      void invoke(WatchEventsListener listener, WebSocket webSocket) {
        listener.onFailure(webSocket, new IOException("connection reset"), null);
      }
    };

    private final String methodName;

    TerminationCallback(String methodName) {
      this.methodName = methodName;
    }

    abstract void invoke(WatchEventsListener listener, WebSocket webSocket);

    @Override
    public String toString() {
      return methodName;
    }
  }
}
