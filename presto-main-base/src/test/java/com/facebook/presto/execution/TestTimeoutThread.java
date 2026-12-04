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
package com.facebook.presto.execution;

import com.facebook.airlift.units.Duration;
import org.testng.annotations.AfterClass;
import org.testng.annotations.Test;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static com.google.common.util.concurrent.Uninterruptibles.awaitUninterruptibly;
import static java.lang.Thread.State.BLOCKED;
import static java.util.concurrent.Executors.newSingleThreadScheduledExecutor;
import static java.util.concurrent.TimeUnit.HOURS;
import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertThrows;
import static org.testng.Assert.assertTrue;

public class TestTimeoutThread
{
    private final ScheduledExecutorService executor = newSingleThreadScheduledExecutor();

    @AfterClass(alwaysRun = true)
    public void tearDown()
    {
        executor.shutdownNow();
    }

    @Test(timeOut = 60_000)
    public void testExpiresWhenItInterrupts()
    {
        try (TimeoutThread timeoutThread = new TimeoutThread(Thread.currentThread(), executor, new Duration(10, MILLISECONDS))) {
            assertThrows(InterruptedException.class, () -> new CountDownLatch(1).await());
            assertTrue(timeoutThread.hasExpired());
        }
    }

    @Test(timeOut = 60_000)
    public void testNotExpiredBeforeTimeout()
    {
        try (TimeoutThread timeoutThread = new TimeoutThread(Thread.currentThread(), executor, new Duration(1, HOURS))) {
            assertFalse(timeoutThread.hasExpired());
        }
    }

    @Test(timeOut = 60_000)
    public void testTimeoutRunningAfterCloseDoesNotInterrupt()
    {
        AtomicReference<Runnable> timeout = new AtomicReference<>();
        ScheduledExecutorService timer = new ScheduledThreadPoolExecutor(1)
        {
            @Override
            public ScheduledFuture<?> schedule(Runnable command, long delay, TimeUnit unit)
            {
                timeout.set(command);
                return super.schedule(command, delay, unit);
            }
        };
        try {
            TimeoutThread timeoutThread = new TimeoutThread(Thread.currentThread(), timer, new Duration(1, HOURS));
            timeoutThread.close();
            // A timer thread that started the timeout just before close() can run it after close() returns
            timeout.get().run();
            assertFalse(Thread.interrupted());
            assertFalse(timeoutThread.hasExpired());
        }
        finally {
            timer.shutdownNow();
        }
    }

    @Test(timeOut = 60_000)
    public void testCloseWaitsForRunningTimeout()
            throws Exception
    {
        CountDownLatch interrupting = new CountDownLatch(1);
        CountDownLatch finishInterrupt = new CountDownLatch(1);
        AtomicBoolean interrupted = new AtomicBoolean();
        Thread thread = new Thread()
        {
            @Override
            public void interrupt()
            {
                interrupting.countDown();
                awaitUninterruptibly(finishInterrupt);
                interrupted.set(true);
            }
        };
        TimeoutThread timeoutThread = new TimeoutThread(thread, executor, new Duration(0, MILLISECONDS));
        Thread closer = new Thread(timeoutThread::close);
        try {
            interrupting.await();
            closer.start();
            long deadline = System.nanoTime() + SECONDS.toNanos(10);
            while (closer.getState() != BLOCKED && closer.isAlive() && System.nanoTime() < deadline) {
                Thread.yield();
            }
            assertEquals(closer.getState(), BLOCKED, "close() did not wait while the timeout was interrupting the thread");
        }
        finally {
            finishInterrupt.countDown();
        }
        closer.join();
        assertTrue(interrupted.get());
        assertTrue(timeoutThread.hasExpired());
    }
}
