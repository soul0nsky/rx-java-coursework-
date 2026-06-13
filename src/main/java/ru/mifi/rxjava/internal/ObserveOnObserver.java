package ru.mifi.rxjava.internal;

import ru.mifi.rxjava.Emitter;
import ru.mifi.rxjava.Observer;
import ru.mifi.rxjava.schedulers.Scheduler;

import java.util.Queue;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Реализация оператора {@code observeOn}. Переносит доставку сигналов в поток
 * указанного {@link Scheduler}: всё, что стоит ниже по цепочке (последующие
 * операторы и подписчик), выполняется уже в потоке планировщика.
 * <p>
 * Наивный вариант «каждый сигнал — отдельная задача в пул» ломается на
 * многопоточных планировщиках (io/computation): задачи могут выполниться не в том
 * порядке, а терминальный сигнал — обогнать ещё не доставленные {@code onNext}.
 * Поэтому здесь применён классический приём <b>сериализованного слива</b>
 * (queue-drain / trampoline):
 * <ul>
 *   <li>элементы складываются в потокобезопасную очередь;</li>
 *   <li>счётчик {@code wip} (work-in-progress) гарантирует, что в любой момент
 *       активна не более одной задачи-слива, поэтому сигналы доставляются строго
 *       по очереди и без гонок — независимо от числа потоков в пуле.</li>
 * </ul>
 * В отличие от {@code subscribeOn} (переносит запуск источника), {@code observeOn}
 * переносит доставку и может ставиться в цепочке несколько раз.
 *
 * @param <T> тип элемента
 */
public final class ObserveOnObserver<T> implements Observer<T> {

    private final Emitter<T> downstream;
    private final Scheduler scheduler;

    private final Queue<T> queue = new ConcurrentLinkedQueue<>();
    private final AtomicInteger wip = new AtomicInteger(0);

    // Помечают «верхний» поток завершённым; читаются сливом. volatile — для видимости.
    private volatile boolean done = false;
    private volatile Throwable error;

    public ObserveOnObserver(Emitter<T> downstream, Scheduler scheduler) {
        this.downstream = downstream;
        this.scheduler = scheduler;
    }

    @Override
    public void onNext(T item) {
        if (done) {
            return;
        }
        queue.offer(item);
        schedule();
    }

    @Override
    public void onError(Throwable t) {
        if (done) {
            return;
        }
        error = t;
        done = true;
        schedule();
    }

    @Override
    public void onComplete() {
        if (done) {
            return;
        }
        done = true;
        schedule();
    }

    /** Запустить слив, только если он ещё не идёт (переход счётчика 0 -> 1). */
    private void schedule() {
        if (wip.getAndIncrement() == 0) {
            scheduler.execute(this::drain);
        }
    }

    /**
     * Сливает очередь в downstream. Благодаря {@code wip} одновременно работает
     * только один слив, поэтому порядок элементов и потокобезопасность доставки
     * сохраняются, даже если разные итерации слива выполняются разными потоками пула.
     */
    private void drain() {
        int missed = 1;
        while (true) {
            for (;;) {
                if (downstream.isDisposed()) {
                    queue.clear();
                    return;
                }
                boolean upstreamDone = done;
                T item = queue.poll();
                boolean empty = item == null;

                if (upstreamDone && empty) {
                    if (error != null) {
                        downstream.onError(error);
                    } else {
                        downstream.onComplete();
                    }
                    return;
                }
                if (empty) {
                    break;
                }
                downstream.onNext(item);
            }
            // Учитываем сигналы, пришедшие за время слива; если новых нет — выходим.
            missed = wip.addAndGet(-missed);
            if (missed == 0) {
                return;
            }
        }
    }
}
