package ru.mifi.rxjava.internal;

import ru.mifi.rxjava.Emitter;

import java.util.function.Function;

/**
 * Оператор {@code map}: применяет функцию к каждому элементу и отдаёт результат
 * вниз по цепочке. Если функция бросает исключение — поток завершается ошибкой
 * через {@code onError}, а не «падает» наружу.
 *
 * @param <I> исходный тип элемента
 * @param <O> тип после преобразования
 */
public final class MapObserver<I, O> extends OperatorObserver<I, O> {

    private final Function<? super I, ? extends O> mapper;

    public MapObserver(Emitter<O> downstream, Function<? super I, ? extends O> mapper) {
        super(downstream);
        this.mapper = mapper;
    }

    @Override
    public void onNext(I item) {
        if (isFinished()) {
            return;
        }
        O mapped;
        try {
            mapped = mapper.apply(item);
        } catch (Throwable t) {
            failDownstream(t);
            return;
        }
        downstream.onNext(mapped);
    }
}
