package ru.mifi.rxjava.schedulers;

import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

/**
 * Планировщик для вычислительной нагрузки — аналог {@code Schedulers.computation()}.
 * <p>
 * Под капотом {@code FixedThreadPool} c числом потоков, равным количеству ядер.
 * Для CPU-bound задач больше потоков, чем ядер, не ускоряет работу, а только
 * добавляет накладные расходы на переключение контекста, поэтому размер пула
 * фиксирован.
 */
public final class ComputationScheduler implements Scheduler {

    private final ExecutorService pool;

    public ComputationScheduler() {
        int cores = Runtime.getRuntime().availableProcessors();
        this.pool = Executors.newFixedThreadPool(cores, new NamedThreadFactory("rx-computation"));
    }

    @Override
    public void execute(Runnable task) {
        pool.execute(task);
    }

    @Override
    public void shutdown() {
        pool.shutdown();
    }
}
