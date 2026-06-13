package ru.mifi.rxjava.schedulers;

import java.util.concurrent.ThreadFactory;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Фабрика потоков с человекочитаемыми именами вида {@code "rx-io-1"}.
 * <p>
 * Осмысленные имена нужны в двух местах: в логах/стек-трейсах при отладке и в
 * тестах, которые проверяют, в каком потоке отработал оператор, через
 * {@code Thread.currentThread().getName()}.
 * <p>
 * Все потоки помечаются как daemon — фоновые пулы не должны удерживать JVM от
 * завершения, что повторяет поведение настоящей RxJava.
 */
public final class NamedThreadFactory implements ThreadFactory {

    private final String prefix;
    private final AtomicInteger seq = new AtomicInteger(0);

    public NamedThreadFactory(String prefix) {
        this.prefix = prefix;
    }

    @Override
    public Thread newThread(Runnable runnable) {
        Thread thread = new Thread(runnable, prefix + "-" + seq.incrementAndGet());
        thread.setDaemon(true);
        return thread;
    }
}
