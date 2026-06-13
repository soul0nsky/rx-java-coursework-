package ru.mifi.rxjava;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import ru.mifi.rxjava.schedulers.Scheduler;
import ru.mifi.rxjava.schedulers.Schedulers;

import java.util.Set;
import java.util.concurrent.ConcurrentSkipListSet;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

@DisplayName("Schedulers: выполнение в именованных потоках")
class SchedulerTest {

    @Test
    @DisplayName("io выполняет задачу в потоке rx-io-*")
    void ioRunsOnNamedThread() throws InterruptedException {
        assertRunsOnPrefix(Schedulers.io(), "rx-io-");
    }

    @Test
    @DisplayName("computation выполняет задачу в потоке rx-computation-*")
    void computationRunsOnNamedThread() throws InterruptedException {
        assertRunsOnPrefix(Schedulers.computation(), "rx-computation-");
    }

    @Test
    @DisplayName("single выполняет все задачи в одном потоке rx-single-1")
    void singleSerializesOnOneThread() throws InterruptedException {
        Scheduler single = Schedulers.single();
        Set<String> threads = new ConcurrentSkipListSet<>();
        CountDownLatch latch = new CountDownLatch(10);

        for (int i = 0; i < 10; i++) {
            single.execute(() -> {
                threads.add(Thread.currentThread().getName());
                latch.countDown();
            });
        }

        assertTrue(latch.await(2, TimeUnit.SECONDS), "задачи не успели выполниться");
        assertEquals(Set.of("rx-single-1"), threads);
    }

    private static void assertRunsOnPrefix(Scheduler scheduler, String prefix) throws InterruptedException {
        AtomicReference<String> threadName = new AtomicReference<>();
        CountDownLatch latch = new CountDownLatch(1);

        scheduler.execute(() -> {
            threadName.set(Thread.currentThread().getName());
            latch.countDown();
        });

        assertTrue(latch.await(2, TimeUnit.SECONDS), "задача не выполнилась вовремя");
        assertTrue(threadName.get().startsWith(prefix),
                "ожидался префикс " + prefix + ", получено " + threadName.get());
    }
}
