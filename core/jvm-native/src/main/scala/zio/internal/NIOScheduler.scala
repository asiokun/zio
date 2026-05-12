/*
 * Copyright 2021-2024 John A. De Goes and the ZIO Contributors
 *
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

package zio.internal

import zio._
import zio.stacktracer.TracingImplicits.disableAutoTrace

import java.util.concurrent.ConcurrentLinkedQueue
import java.util.concurrent.atomic.{AtomicInteger, AtomicLong}
import java.util.concurrent.locks.LockSupport
import scala.concurrent.{BlockContext, CanAwait}

/**
 * A `NIOScheduler` is an `Executor` that implements the Least-Loaded (LL)
 * scheduling strategy, inspired by the NIO async runtime for Rust.
 *
 * Unlike the work-stealing `ZScheduler`, each worker has its own dedicated
 * MPSC queue. When a task is submitted, the scheduler selects the worker with
 * the fewest pending tasks and dispatches the task directly to that worker's
 * queue. This eliminates contention on a shared injector queue, which
 * benefits high-concurrency workloads.
 *
 * @see
 *   [[https://nurmohammed840.github.io/posts/announcing-nio/]]
 */
private final class NIOScheduler extends Executor { self =>
  import NIOScheduler._

  private[this] val poolSize = NIOScheduler.poolSize
  private[this] val workers  = Array.tabulate(poolSize)(makeWorker)

  workers.foreach(_.start())

  override private[zio] def isCurrentThreadInExecutor: Boolean =
    Thread.currentThread().isInstanceOf[NIOScheduler.Worker]

  def metrics(implicit unsafe: Unsafe): Option[ExecutionMetrics] = {
    val m = new ExecutionMetrics {
      def capacity: Int = Int.MaxValue
      def concurrency: Int = poolSize
      def size: Int = {
        var total = 0
        var i     = 0
        while (i < poolSize) {
          total += workers(i).pending.get()
          i += 1
        }
        total
      }
      def workersCount: Int = poolSize
      def dequeuedCount: Long = {
        var total = 0L
        var i     = 0
        while (i < poolSize) {
          total += workers(i).opCount.get()
          i += 1
        }
        total
      }
      def enqueuedCount: Long = {
        var total = 0L
        var i     = 0
        while (i < poolSize) {
          val w = workers(i)
          total += w.opCount.get() + w.pending.get()
          i += 1
        }
        total
      }
    }
    Some(m)
  }

  def submit(runnable: Runnable)(implicit unsafe: Unsafe): Boolean = {
    findLeastLoaded().enqueue(runnable)
    true
  }

  // Find the worker with the smallest number of pending (queued) tasks.
  private[this] def findLeastLoaded(): Worker = {
    var best     = workers(0)
    var bestLoad = best.pending.get()
    var i        = 1
    while (i < poolSize) {
      val w    = workers(i)
      val load = w.pending.get()
      if (load < bestLoad) {
        best     = w
        bestLoad = load
      }
      i += 1
    }
    best
  }

  private[this] def makeWorker(id: Int): Worker =
    new Worker {

      override def run(): Unit = {
        while (!isInterrupted) {
          var r = queue.poll()
          if (r ne null) {
            // Drain all currently available tasks before potentially parking.
            while (r ne null) {
              pending.decrementAndGet()
              r.run()
              opCount.incrementAndGet()
              r = queue.poll()
            }
          } else {
            // Queue is empty; park until a new task is submitted.
            LockSupport.park()
          }
        }
      }

      override def blockOn[T](thunk: => T)(implicit permission: CanAwait): T =
        thunk

      setName(s"ZScheduler-NIO-Worker-$id")
      setDaemon(true)
    }
}

private object NIOScheduler {

  private val poolSize = java.lang.Runtime.getRuntime.availableProcessors

  /**
   * A `Worker` is a thread that owns a dedicated task queue. Tasks are
   * submitted by the scheduler and drained in FIFO order.
   */
  private sealed abstract class Worker extends Thread with BlockContext {

    /** Pending tasks waiting to be executed. */
    val queue: ConcurrentLinkedQueue[Runnable] = new ConcurrentLinkedQueue[Runnable]()

    /** Approximate count of tasks currently in the queue, used for LL selection. */
    val pending: AtomicInteger = new AtomicInteger(0)

    /** Total number of tasks completed by this worker (for metrics). */
    val opCount: AtomicLong = new AtomicLong(0L)

    /** Enqueue a task and wake the worker if it is parked. */
    final def enqueue(runnable: Runnable): Unit = {
      queue.offer(runnable)
      pending.incrementAndGet()
      // LockSupport.unpark is a no-op if the thread is already running;
      // if it is parked, it will be woken immediately.
      LockSupport.unpark(this)
    }
  }
}
