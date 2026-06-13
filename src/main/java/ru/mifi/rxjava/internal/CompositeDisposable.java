package ru.mifi.rxjava.internal;

import ru.mifi.rxjava.Disposable;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Набор подписок, которыми удобно управлять как единым целым. Нужен прежде всего
 * для {@code flatMap}: туда складываются подписка на внешний поток и подписки на
 * каждый внутренний Observable, а {@link #dispose()} отменяет их все сразу.
 * <p>
 * Потокобезопасен. Если {@link #add(Disposable)} вызывается уже после dispose,
 * переданная подписка отменяется немедленно — так новые внутренние потоки не
 * «убегут» после общей отмены.
 */
public final class CompositeDisposable implements Disposable {

    private final AtomicBoolean disposed = new AtomicBoolean(false);

    // Доступ под монитором this; читаем флаг disposed до входа в критическую секцию.
    private List<Disposable> resources = new ArrayList<>();

    public void add(Disposable resource) {
        if (!disposed.get()) {
            synchronized (this) {
                if (!disposed.get()) {
                    resources.add(resource);
                    return;
                }
            }
        }
        // Сюда попадаем, только если контейнер уже закрыт.
        resource.dispose();
    }

    @Override
    public void dispose() {
        if (disposed.getAndSet(true)) {
            return;
        }
        List<Disposable> snapshot;
        synchronized (this) {
            snapshot = resources;
            resources = new ArrayList<>();
        }
        for (Disposable resource : snapshot) {
            try {
                resource.dispose();
            } catch (Throwable ignored) {
                // dispose по контракту не бросает; перестраховка на случай чужого кода.
            }
        }
    }

    @Override
    public boolean isDisposed() {
        return disposed.get();
    }
}
