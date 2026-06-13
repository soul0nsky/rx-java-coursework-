package ru.mifi.rxjava;

/**
 * «Ручка» подписки, позволяющая её отменить. Возвращается из
 * {@code Observable.subscribe(...)}. После {@link #dispose()} источник должен
 * прекратить присылать элементы (синхронные источники проверяют это через
 * {@code Emitter.isDisposed()}).
 */
public interface Disposable {

    /** Отменить подписку. Повторные вызовы безопасны и ничего не делают. */
    void dispose();

    /** Была ли подписка уже отменена (или поток завершён). */
    boolean isDisposed();
}
