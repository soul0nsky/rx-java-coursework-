package ru.mifi.rxjava.internal;

import ru.mifi.rxjava.Observer;

import java.util.function.Consumer;

/**
 * Адаптер, превращающий три лямбды в полноценный {@link Observer}. Позволяет
 * подписываться компактно — {@code observable.subscribe(System.out::println)} —
 * не объявляя анонимный класс на каждый вызов.
 *
 * @param <T> тип элемента
 */
public final class LambdaObserver<T> implements Observer<T> {

    private final Consumer<? super T> onNext;
    private final Consumer<? super Throwable> onError;
    private final Runnable onComplete;

    public LambdaObserver(Consumer<? super T> onNext,
                          Consumer<? super Throwable> onError,
                          Runnable onComplete) {
        this.onNext = onNext;
        this.onError = onError;
        this.onComplete = onComplete;
    }

    @Override
    public void onNext(T item) {
        onNext.accept(item);
    }

    @Override
    public void onError(Throwable error) {
        onError.accept(error);
    }

    @Override
    public void onComplete() {
        onComplete.run();
    }
}
