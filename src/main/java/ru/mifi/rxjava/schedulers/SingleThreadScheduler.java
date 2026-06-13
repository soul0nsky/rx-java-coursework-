package ru.mifi.rxjava.schedulers;

import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

/**
 * Планировщик на одном потоке — аналог {@code Schedulers.single()}.
 * <p>
 * Все задачи выполняются строго последовательно в единственном потоке. Это даёт
 * гарантию порядка и отсутствие гонок при работе с разделяемым состоянием —
 * удобно как «потокобезопасная по построению» точка доставки в {@code observeOn}.
 */
public final class SingleThreadScheduler implements Scheduler {

    private final ExecutorService pool =
            Executors.newSingleThreadExecutor(new NamedThreadFactory("rx-single"));

    @Override
    public void execute(Runnable task) {
        pool.execute(task);
    }

    @Override
    public void shutdown() {
        pool.shutdown();
    }
}
