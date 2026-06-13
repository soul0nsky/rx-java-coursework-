package ru.mifi.rxjava.internal;

import ru.mifi.rxjava.Emitter;

import java.util.function.Predicate;

/**
 * Оператор {@code filter}: пропускает вниз только те элементы, для которых
 * предикат вернул {@code true}. Тип элемента не меняется, поэтому вход и выход
 * совпадают ({@code T -> T}). Исключение из предиката превращается в {@code onError}.
 *
 * @param <T> тип элемента
 */
public final class FilterObserver<T> extends OperatorObserver<T, T> {

    private final Predicate<? super T> predicate;

    public FilterObserver(Emitter<T> downstream, Predicate<? super T> predicate) {
        super(downstream);
        this.predicate = predicate;
    }

    @Override
    public void onNext(T item) {
        if (isFinished()) {
            return;
        }
        boolean keep;
        try {
            keep = predicate.test(item);
        } catch (Throwable t) {
            failDownstream(t);
            return;
        }
        if (keep) {
            downstream.onNext(item);
        }
    }
}
