/*
 * Copyright 2022-2026, Zhichun Wu
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     https://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package io.github.jdbcx;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import org.testng.Assert;
import org.testng.annotations.Test;

public class ThreadsTest {
    @Test(groups = { "unit" })
    public void testCustomThreadFactory() {
        Threads.CustomThreadFactory factory = new Threads.CustomThreadFactory("worker", false, Thread.MAX_PRIORITY);
        Thread thread = factory.newThread(() -> {
        });
        Assert.assertTrue(thread.getName().startsWith("worker"));
        Assert.assertFalse(thread.isDaemon());
        Assert.assertEquals(thread.getPriority(), Thread.MAX_PRIORITY);
        Assert.assertNotNull(thread.getUncaughtExceptionHandler());
        thread.getUncaughtExceptionHandler().uncaughtException(thread, new RuntimeException("expected"));

        final AtomicReference<String> name = new AtomicReference<>();
        Thread objThread = new Threads.CustomThreadFactory(new Object()).newThread(() -> {
        });
        name.set(objThread.getName());
        Assert.assertTrue(name.get().startsWith("Object@"));
        Assert.assertTrue(objThread.isDaemon());

        Thread nullThread = new Threads.CustomThreadFactory(null, true, Thread.MIN_PRIORITY).newThread(() -> {
        });
        Assert.assertTrue(nullThread.getName().startsWith("CustomThreadFactory@"));
        Assert.assertEquals(nullThread.getPriority(), Thread.MIN_PRIORITY);
        Assert.assertTrue(nullThread.isDaemon());

        Assert.assertThrows(IllegalArgumentException.class,
                () -> new Threads.CustomThreadFactory("worker", true, Thread.MIN_PRIORITY - 1));
        Assert.assertThrows(IllegalArgumentException.class,
                () -> new Threads.CustomThreadFactory("worker", true, Thread.MAX_PRIORITY + 1));
    }

    @Test(groups = { "unit" })
    public void testPools() throws Exception {
        ExecutorService cached = Threads.newCachedPool(null, 1000L);
        try {
            Assert.assertEquals(cached.submit(() -> 1).get().intValue(), 1);
            Assert.assertTrue(((ThreadPoolExecutor) cached).getCorePoolSize() == 0);
        } finally {
            cached.shutdownNow();
        }

        ExecutorService p1 = Threads.newPool("p1", 2, 0);
        try {
            ThreadPoolExecutor tpe = (ThreadPoolExecutor) p1;
            Assert.assertEquals(tpe.getCorePoolSize(), Constants.MIN_CORE_THREADS);
            Assert.assertEquals(tpe.getMaximumPoolSize(), Constants.MIN_CORE_THREADS);
            Assert.assertTrue(tpe.allowsCoreThreadTimeOut());
        } finally {
            p1.shutdownNow();
        }

        ExecutorService p2 = Threads.newPool("p2", 2, 8, 10, 0L, true);
        try {
            ThreadPoolExecutor tpe = (ThreadPoolExecutor) p2;
            Assert.assertEquals(tpe.getCorePoolSize(), Constants.MIN_CORE_THREADS);
            Assert.assertEquals(tpe.getMaximumPoolSize(), Constants.MIN_CORE_THREADS * 2);
            Assert.assertEquals(tpe.getQueue().remainingCapacity(), 10);
        } finally {
            p2.shutdownNow();
        }

        ExecutorService p3 = Threads.newPool("p3", 2, 8, 0, 100L, false, new ThreadPoolExecutor.DiscardPolicy());
        try {
            ThreadPoolExecutor tpe = (ThreadPoolExecutor) p3;
            Assert.assertEquals(tpe.getCorePoolSize(), Constants.MIN_CORE_THREADS);
            Assert.assertEquals(tpe.getMaximumPoolSize(), Constants.MIN_CORE_THREADS);
            Assert.assertEquals(tpe.getKeepAliveTime(TimeUnit.MILLISECONDS), 100L);
            Assert.assertFalse(tpe.allowsCoreThreadTimeOut());
        } finally {
            p3.shutdownNow();
        }

        ScheduledExecutorService scheduler = Threads.newSingleThreadScheduler("scheduler-");
        try {
            CountDownLatch latch = new CountDownLatch(1);
            scheduler.schedule(latch::countDown, 0L, TimeUnit.MILLISECONDS);
            Assert.assertTrue(latch.await(5L, TimeUnit.SECONDS));
        } finally {
            scheduler.shutdownNow();
        }
    }
}
