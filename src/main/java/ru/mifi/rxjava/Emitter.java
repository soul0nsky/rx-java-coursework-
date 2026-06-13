package ru.mifi.rxjava;

/**
 * Инструмент источника для отправки сигналов подписчику. Именно такой объект
 * получает лямбда внутри {@code Observable.create(...)}.
 * <p>
 * Наследует {@link Observer}, чтобы операторы могли передавать его дальше по
 * цепочке как обычного наблюдателя, без промежуточных адаптеров.
 *
 * @param <T> тип элементов потока
 */
public interface Emitter<T> extends Observer<T> {

    /** Отменена ли подписка / завершён ли поток — источнику стоит остановиться. */
    boolean isDisposed();

    /** Зарегистрировать upstream-Disposable для каскадной отмены вверх по цепочке. */
    void setDisposable(Disposable disposable);
}
