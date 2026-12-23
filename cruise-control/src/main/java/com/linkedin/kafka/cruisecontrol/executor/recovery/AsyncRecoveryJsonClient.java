/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package com.linkedin.kafka.cruisecontrol.executor.recovery;

import java.io.ByteArrayOutputStream;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.Executors;
import java.util.concurrent.Flow;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.Consumer;


/** Shared bounded request lifecycle for the two recovery observation sources. */
final class AsyncRecoveryJsonClient implements AutoCloseable {
  private static final int MAX_RESPONSE_BYTES = 1_048_576;
  private final Object _lock = new Object();
  private final URI _endpoint;
  private final long _periodNanos;
  private final Duration _timeout;
  private final long _timeoutNanos;
  private final HttpClient _http;
  private final Consumer<String> _body;
  private final Consumer<String> _error;
  private final ScheduledExecutorService _scheduler;
  private CompletableFuture<HttpResponse<String>> _rawGet;
  private CompletableFuture<Void> _get;
  private CompletableFuture<HttpResponse<String>> _post;
  private boolean _started;
  private volatile boolean _closed;

  AsyncRecoveryJsonClient(URI endpoint, Duration period, Duration timeout, Consumer<String> body, Consumer<String> error) {
    validateEndpoint(endpoint);
    _periodNanos = positiveNanos(period);
    _timeoutNanos = positiveNanos(timeout);
    _endpoint = endpoint;
    _timeout = timeout;
    _body = Objects.requireNonNull(body);
    _error = Objects.requireNonNull(error);
    _http = HttpClient.newBuilder().connectTimeout(timeout.compareTo(Duration.ofSeconds(3)) < 0
                                                  ? timeout : Duration.ofSeconds(3)).build();
    _scheduler = Executors.newSingleThreadScheduledExecutor(action -> {
      Thread thread = new Thread(action, "recovery-json-poller");
      thread.setDaemon(true);
      return thread;
    });
  }

  void start() {
    synchronized (_lock) {
      if (!_closed && !_started) {
        _started = true;
        _scheduler.scheduleWithFixedDelay(this::fetchOnce, 0, _periodNanos, TimeUnit.NANOSECONDS);
      }
    }
  }

  CompletableFuture<Void> fetchOnce() {
    CompletableFuture<Void> completed;
    CompletableFuture<HttpResponse<String>> raw;
    synchronized (_lock) {
      if (_closed) {
        return CompletableFuture.completedFuture(null);
      }
      if (_get != null && !_get.isDone()) {
        return _get;
      }
      completed = new CompletableFuture<>();
      _get = completed;
      try {
        raw = _http.sendAsync(HttpRequest.newBuilder(_endpoint).timeout(_timeout).GET().build(),
                              response -> new BoundedBodySubscriber());
      } catch (RuntimeException failure) {
        raw = CompletableFuture.failedFuture(failure);
      }
      _rawGet = raw;
    }
    withDeadline(raw).whenComplete((response, failure) -> finishGet(response, failure, completed));
    return completed;
  }

  private void finishGet(HttpResponse<String> response, Throwable failure, CompletableFuture<Void> completed) {
    try {
      if (!_closed) {
        if (failure != null) {
          _error.accept(isOversized(failure) ? "RESPONSE_TOO_LARGE" : "HTTP_ERROR");
        } else if (response.statusCode() != 200) {
          _error.accept("HTTP_" + response.statusCode());
        } else {
          _body.accept(response.body());
        }
      }
    } catch (RuntimeException invalid) {
      if (!_closed) {
        _error.accept("INVALID_RESPONSE: " + invalid.getMessage());
      }
    } finally {
      completed.complete(null);
    }
  }

  CompletableFuture<String> post(URI endpoint, String json) {
    validateEndpoint(endpoint);
    CompletableFuture<HttpResponse<String>> raw;
    synchronized (_lock) {
      if (_closed || (_post != null && !_post.isDone())) {
        return CompletableFuture.failedFuture(new IllegalStateException("barrier transport is closed or busy"));
      }
      raw = _http.sendAsync(HttpRequest.newBuilder(endpoint).timeout(_timeout)
          .header("Content-Type", "application/json").POST(HttpRequest.BodyPublishers.ofString(json)).build(),
          response -> new BoundedBodySubscriber());
      _post = raw;
    }
    return withDeadline(raw).thenApply(response -> {
      if (_closed) {
        throw new java.util.concurrent.CancellationException("barrier transport is closed");
      }
      if (response.statusCode() != 200) {
        throw new IllegalArgumentException("barrier HTTP response: " + response.statusCode());
      }
      return response.body();
    });
  }

  @Override
  public void close() {
    CompletableFuture<?> rawGet;
    CompletableFuture<?> get;
    CompletableFuture<?> post;
    synchronized (_lock) {
      _closed = true;
      rawGet = _rawGet;
      get = _get;
      post = _post;
    }
    if (rawGet != null) {
      rawGet.cancel(true);
    }
    if (get != null) {
      get.cancel(true);
    }
    if (post != null) {
      post.cancel(true);
    }
    _scheduler.shutdownNow();
  }

  static void validateEndpoint(URI endpoint) {
    if (endpoint == null || endpoint.getHost() == null
        || !("http".equals(endpoint.getScheme()) || "https".equals(endpoint.getScheme()))) {
      throw new IllegalArgumentException("recovery source must be an absolute HTTP(S) URI");
    }
  }

  private static long positiveNanos(Duration duration) {
    try {
      if (duration != null && !duration.isNegative() && !duration.isZero()) {
        return duration.toNanos();
      }
    } catch (ArithmeticException overflow) {
      throw new IllegalArgumentException("HTTP durations must fit in positive nanoseconds", overflow);
    }
    throw new IllegalArgumentException("HTTP durations must fit in positive nanoseconds");
  }

  private CompletableFuture<HttpResponse<String>> withDeadline(CompletableFuture<HttpResponse<String>> raw) {
    CompletableFuture<HttpResponse<String>> timed = raw.copy().orTimeout(_timeoutNanos, TimeUnit.NANOSECONDS);
    timed.whenComplete((response, failure) -> {
      if (failure instanceof TimeoutException) {
        raw.cancel(true);
      }
    });
    return timed;
  }

  private static boolean isOversized(Throwable failure) {
    Throwable cause = failure;
    while (cause != null) {
      if (cause instanceof ResponseTooLargeException) {
        return true;
      }
      cause = cause.getCause();
    }
    return false;
  }

  private static final class ResponseTooLargeException extends IllegalArgumentException {
    private static final long serialVersionUID = 1L;

    private ResponseTooLargeException() {
      super("RESPONSE_TOO_LARGE");
    }
  }

  private static final class BoundedBodySubscriber implements HttpResponse.BodySubscriber<String> {
    private final CompletableFuture<String> _result = new CompletableFuture<>();
    private final ByteArrayOutputStream _bytes = new ByteArrayOutputStream();
    private Flow.Subscription _subscription;

    @Override
    public CompletionStage<String> getBody() {
      return _result;
    }

    @Override
    public void onSubscribe(Flow.Subscription subscription) {
      if (_subscription != null) {
        subscription.cancel();
        return;
      }
      _subscription = subscription;
      subscription.request(1);
    }

    @Override
    public void onNext(List<ByteBuffer> buffers) {
      if (_result.isDone()) {
        return;
      }
      for (ByteBuffer buffer : buffers) {
        if (buffer.remaining() > MAX_RESPONSE_BYTES - _bytes.size()) {
          _result.completeExceptionally(new ResponseTooLargeException());
          _subscription.cancel();
          return;
        }
        byte[] chunk = new byte[buffer.remaining()];
        buffer.get(chunk);
        _bytes.write(chunk, 0, chunk.length);
      }
      _subscription.request(1);
    }

    @Override
    public void onError(Throwable failure) {
      _result.completeExceptionally(failure);
    }

    @Override
    public void onComplete() {
      _result.complete(_bytes.toString(StandardCharsets.UTF_8));
    }
  }
}
