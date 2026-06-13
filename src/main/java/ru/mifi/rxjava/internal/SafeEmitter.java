package ru.mifi.rxjava.internal;

import ru.mifi.rxjava.Disposable;
import ru.mifi.rxjava.Emitter;
import ru.mifi.rxjava.Observer;

import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Эмиттер, который выдаётся источнику внутри {@code Observable.create(...)}.
 * <p>
 * Одновременно является {@link Disposable}, поэтому именно его возвращает
 * {@code subscribe(...)} как «ручку» подписки. Главная задача класса —
 * охранять реактивный контракт: последовательность сигналов всегда имеет вид
 * {@code onNext* (onComplete | onError)?}, и после любого терминального сигнала
 * (или после отмены) все дальнейшие вызовы молча игнорируются.
 * <p>
 * Пользовательский код в {@code create(...)} не обязан быть аккуратным —
 * корректность гарантируется здесь, а не доверяется источнику.
 */
public final class SafeEmitter<T> implements Emitter<T>, Disposable {

    /** Подписчик, которому доставляются сигналы (следующее звено цепочки). */
    private final Observer<? super T> target;

    /** true после первого терминального сигнала либо после dispose(). */
    private final AtomicBoolean terminated = new AtomicBoolean(false);

    /** Подписка уровнем выше — отменяется каскадно при нашей отмене. */
    private final AtomicReference<Disposable> parent = new AtomicReference<>();

    public SafeEmitter(Observer<? super T> target) {
        this.target = target;
    }

    @Override
    public void onNext(T item) {
        // Никакого CAS: onNext не меняет состояние, достаточно прочитать флаг.
        if (terminated.get()) {
            return;
        }
        target.onNext(item);
    }

    @Override
    public void onError(Throwable error) {
        if (terminated.getAndSet(true)) {
            return;
        }
        target.onError(error);
        cancelParent();
    }

    @Override
    public void onComplete() {
        if (terminated.getAndSet(true)) {
            return;
        }
        target.onComplete();
        cancelParent();
    }

    @Override
    public boolean isDisposed() {
        return terminated.get();
    }

    @Override
    public void dispose() {
        if (terminated.getAndSet(true)) {
            return;
        }
        cancelParent();
    }

    @Override
    public void setDisposable(Disposable upstream) {
        // Если поток уже закрыт к моменту регистрации — сразу гасим upstream.
        if (terminated.get()) {
            upstream.dispose();
            return;
        }
        parent.set(upstream);
        // Повторная проверка: dispose() мог проскочить между get() и set()
        // (актуально для subscribeOn, где регистрация идёт из другого потока).
        if (terminated.get()) {
            upstream.dispose();
        }
    }

    private void cancelParent() {
        Disposable upstream = parent.getAndSet(null);
        if (upstream != null) {
            upstream.dispose();
        }
    }
}
