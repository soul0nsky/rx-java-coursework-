package ru.mifi.rxjava.internal;

import ru.mifi.rxjava.Disposable;
import ru.mifi.rxjava.Emitter;
import ru.mifi.rxjava.Observable;
import ru.mifi.rxjava.Observer;

import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;

/**
 * Оператор {@code flatMap}. На каждый элемент внешнего потока вызывает mapper,
 * получает внутренний {@link Observable} и подписывается на него. Элементы всех
 * внутренних потоков сливаются в один общий downstream, причём несколько
 * внутренних подписок могут быть активны одновременно (в том числе в разных
 * потоках, если внутри стоит {@code subscribeOn}).
 * <p>
 * Счётчик {@code pending} считает незакрытые подписки: стартовая единица — это
 * внешний поток, плюс по единице на каждый внутренний. {@code onComplete} уходит
 * вниз только когда счётчик дошёл до нуля, то есть закрылись и внешний поток,
 * и все внутренние. Стартовое значение 1 защищает от преждевременного завершения,
 * если внешний поток оказался пустым.
 * <p>
 * Доставка вниз сериализована через {@code synchronized}: внутренние потоки могут
 * приходить параллельно, а downstream-наблюдатель потокобезопасным быть не обязан.
 *
 * @param <I> тип элементов внешнего потока
 * @param <O> тип элементов внутренних потоков
 */
public final class FlatMapObserver<I, O> implements Observer<I> {

    private final Emitter<O> downstream;
    private final Function<? super I, ? extends Observable<O>> mapper;
    private final CompositeDisposable group;

    private final AtomicBoolean terminated = new AtomicBoolean(false);
    private final AtomicInteger pending = new AtomicInteger(1);

    public FlatMapObserver(Emitter<O> downstream,
                           Function<? super I, ? extends Observable<O>> mapper,
                           CompositeDisposable group) {
        this.downstream = downstream;
        this.mapper = mapper;
        this.group = group;
    }

    @Override
    public void onNext(I item) {
        if (terminated.get()) {
            return;
        }
        Observable<O> inner;
        try {
            inner = mapper.apply(item);
        } catch (Throwable t) {
            pushError(t);
            return;
        }
        pending.incrementAndGet();
        Disposable innerSubscription = inner.subscribe(new InnerObserver());
        group.add(innerSubscription);
    }

    @Override
    public void onError(Throwable error) {
        pushError(error);
    }

    @Override
    public void onComplete() {
        // Внешний поток закрылся — снимаем «его» единицу.
        if (pending.decrementAndGet() == 0) {
            pushComplete();
        }
    }

    private synchronized void pushNext(O item) {
        if (terminated.get()) {
            return;
        }
        downstream.onNext(item);
    }

    private synchronized void pushError(Throwable error) {
        if (terminated.getAndSet(true)) {
            return;
        }
        downstream.onError(error);
    }

    private synchronized void pushComplete() {
        if (terminated.getAndSet(true)) {
            return;
        }
        downstream.onComplete();
    }

    /** Подписчик одного внутреннего Observable. */
    private final class InnerObserver implements Observer<O> {

        @Override
        public void onNext(O item) {
            pushNext(item);
        }

        @Override
        public void onError(Throwable error) {
            pushError(error);
        }

        @Override
        public void onComplete() {
            if (pending.decrementAndGet() == 0) {
                pushComplete();
            }
        }
    }
}
