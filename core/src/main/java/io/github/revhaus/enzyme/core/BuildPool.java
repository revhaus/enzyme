/*
 * Copyright 2026 Artem Kupchinskiy
 * SPDX-License-Identifier: Apache-2.0
 */
package io.github.revhaus.enzyme.core;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Semaphore;
import java.util.concurrent.SynchronousQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Runs the independent pieces of one build (hash shards, perfect hash parts) on a few threads.
 * The calling thread always works too; helpers come from one shared
 * pool of daemon threads that die when idle. A build never waits for a helper to become free: all builds of
 * the JVM together use at most {@link #MAX_HELPERS} helpers, and a build that finds none runs on its own
 * thread alone, exactly as with {@code threads = 1}.
 *
 * The result of a build does not depend on the number of threads: every piece is computed from its own input
 * only.
 */
public final class BuildPool {
  /** Helper threads of all concurrent builds together: half the processors. */
  static final int MAX_HELPERS = Math.max(1, Runtime.getRuntime().availableProcessors() / 2);
  private static final Semaphore HELPERS = new Semaphore(MAX_HELPERS);
  private static final AtomicInteger THREAD_ID = new AtomicInteger();
  private static final ExecutorService POOL = new ThreadPoolExecutor(0, Integer.MAX_VALUE, 30, TimeUnit.SECONDS,
      new SynchronousQueue<>(), r -> {
        Thread t = new Thread(r, "enzyme-build-" + THREAD_ID.incrementAndGet());
        t.setDaemon(true);
        return t;
      });

  private BuildPool() {}

  /** Helpers not taken by a running build; equals {@link #MAX_HELPERS} when no build runs. */
  static int freeHelpers() {
    return HELPERS.availablePermits();
  }

  /** The default number of build threads: {@code min(4, processors / 2)}, at least 1. */
  public static int defaultThreads() {
    return Math.max(1, Math.min(4, Runtime.getRuntime().availableProcessors() / 2));
  }

  /** One piece of work; {@code scratch} belongs to the thread that runs it. */
  interface Body<S> {
    S scratch();

    void run(int index, S scratch);
  }

  /** Runs {@code body.run(i, ...)} for every {@code i} in {@code [0, count)}; rethrows the first failure. */
  static <S> void forEach(int threads, int count, Body<S> body) {
    int helpers = Math.min(threads, count) - 1;
    int granted = 0;
    while (granted < helpers && HELPERS.tryAcquire()) {
      granted++;
    }
    AtomicInteger next = new AtomicInteger();
    AtomicReference<Throwable> failure = new AtomicReference<>();
    Runnable work = () -> {
      try {
        S scratch = body.scratch();
        while (failure.get() == null) {
          int i = next.getAndIncrement();
          if (i >= count) {
            break;
          }
          body.run(i, scratch);
        }
      } catch (Throwable t) {
        failure.compareAndSet(null, t);
      }
    };
    if (granted == 0) {
      work.run();
    } else {
      CountDownLatch done = new CountDownLatch(granted);
      int started = 0;
      try {
        for (; started < granted; started++) {
          POOL.execute(() -> {
            try {
              work.run();
            } finally {
              done.countDown();
            }
          });
        }
      } catch (Throwable t) {
        // a helper could not be started: the caller does the rest
        for (int i = started; i < granted; i++) {
          done.countDown();
        }
      }
      work.run();
      boolean interrupted = false;
      while (true) {
        try {
          done.await();
          break;
        } catch (InterruptedException e) {
          interrupted = true;
        }
      }
      HELPERS.release(granted);
      if (interrupted) {
        Thread.currentThread().interrupt();
      }
    }
    Throwable t = failure.get();
    if (t instanceof RuntimeException) {
      throw (RuntimeException) t;
    } else if (t instanceof Error) {
      throw (Error) t;
    } else if (t != null) {
      throw new IllegalStateException(t);
    }
  }
}
