package ru.mifi.rxjava.internal;

import ru.mifi.rxjava.Emitter;
import ru.mifi.rxjava.Observer;

import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Базовый класс для синхронных операторов «один-к-одному» (map, filter).
 * <p>
 * Шаблонный метод (Template Method): вся повторяющаяся обвязка —
 * охрана терминального сигнала, проброс {@code onError}/{@code onComplete}
 * вниз по цепочке и хелпер {@link #failDownstream(Throwable)} — собрана здесь.
 * Конкретному оператору остаётся реализовать только {@link #onNext(Object)}.
 * <p>
 * Так убирается дублирование, которое иначе пришлось бы копировать в каждый
 * оператор-декоратор, и появляется единая точка для логики «exactly-once».
 *
 * @param <I> тип элементов, приходящих сверху (input)
 * @param <O> тип элементов, уходящих вниз (output)
 */
public abstract class OperatorObserver<I, O> implements Observer<I> {

    /** Следующее звено цепочки — куда уходят преобразованные сигналы. */
    protected final Emitter<O> downstream;

    private final AtomicBoolean finished = new AtomicBoolean(false);

    protected OperatorObserver(Emitter<O> downstream) {
        this.downstream = downstream;
    }

    /** Завершён ли уже поток (терминальный сигнал отправлен или была ошибка). */
    protected final boolean isFinished() {
        return finished.get();
    }

    /**
     * Перевести поток в состояние ошибки. Используется наследниками, когда
     * пользовательская функция (mapper/predicate) бросает исключение.
     */
    protected final void failDownstream(Throwable error) {
        if (finished.getAndSet(true)) {
            return;
        }
        downstream.onError(error);
    }

    @Override
    public final void onError(Throwable error) {
        failDownstream(error);
    }

    @Override
    public final void onComplete() {
        if (finished.getAndSet(true)) {
            return;
        }
        downstream.onComplete();
    }

    // onNext оставлен абстрактным: это единственное, что отличает операторы.
    @Override
    public abstract void onNext(I item);
}
