package ru.mifi.rxjava;

import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Тестовый {@link Observer}, который записывает все принятые сигналы для
 * последующих проверок. Терминальный сигнал открывает защёлку {@link #await},
 * что позволяет аккуратно дожидаться результата в асинхронных тестах, не
 * полагаясь на «слепые» Thread.sleep.
 *
 * @param <T> тип элементов
 */
final class RecordingObserver<T> implements Observer<T> {

    private final List<T> values = new CopyOnWriteArrayList<>();
    private final List<String> threads = new CopyOnWriteArrayList<>();
    private final AtomicReference<Throwable> error = new AtomicReference<>();
    private final AtomicInteger completions = new AtomicInteger(0);
    private final CountDownLatch terminal = new CountDownLatch(1);

    @Override
    public void onNext(T item) {
        threads.add(Thread.currentThread().getName());
        values.add(item);
    }

    @Override
    public void onError(Throwable t) {
        error.set(t);
        terminal.countDown();
    }

    @Override
    public void onComplete() {
        completions.incrementAndGet();
        terminal.countDown();
    }

    List<T> values() {
        return List.copyOf(values);
    }

    List<String> threads() {
        return List.copyOf(threads);
    }

    Throwable error() {
        return error.get();
    }

    boolean isCompleted() {
        return completions.get() > 0;
    }

    int completionCount() {
        return completions.get();
    }

    /** Дождаться терминального сигнала. true — дождались, false — таймаут. */
    boolean await(long timeoutMs) throws InterruptedException {
        return terminal.await(timeoutMs, TimeUnit.MILLISECONDS);
    }
}
