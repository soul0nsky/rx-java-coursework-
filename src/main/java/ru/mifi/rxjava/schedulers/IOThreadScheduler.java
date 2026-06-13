package ru.mifi.rxjava.schedulers;

import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

/**
 * Планировщик для I/O-нагрузки — аналог {@code Schedulers.io()}.
 * <p>
 * Под капотом {@code CachedThreadPool}: создаёт потоки по мере надобности и
 * переиспользует освободившиеся. Подходит для блокирующих операций (сеть, диск,
 * БД), где потоки большую часть времени ждут, а не считают, поэтому держать их
 * много — нормально.
 */
public final class IOThreadScheduler implements Scheduler {

    private final ExecutorService pool =
            Executors.newCachedThreadPool(new NamedThreadFactory("rx-io"));

    @Override
    public void execute(Runnable task) {
        pool.execute(task);
    }

    @Override
    public void shutdown() {
        pool.shutdown();
    }
}
