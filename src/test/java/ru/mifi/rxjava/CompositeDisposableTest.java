package ru.mifi.rxjava;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import ru.mifi.rxjava.internal.CompositeDisposable;

import java.util.concurrent.atomic.AtomicBoolean;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

@DisplayName("CompositeDisposable")
class CompositeDisposableTest {

    /** Простой Disposable-флажок для проверки факта отмены. */
    private static Disposable flag(AtomicBoolean target) {
        return new Disposable() {
            @Override
            public void dispose() {
                target.set(true);
            }

            @Override
            public boolean isDisposed() {
                return target.get();
            }
        };
    }

    @Test
    @DisplayName("dispose отменяет всех вложенных")
    void disposesAllChildren() {
        AtomicBoolean a = new AtomicBoolean(false);
        AtomicBoolean b = new AtomicBoolean(false);
        AtomicBoolean c = new AtomicBoolean(false);

        CompositeDisposable group = new CompositeDisposable();
        group.add(flag(a));
        group.add(flag(b));
        group.add(flag(c));
        group.dispose();

        assertTrue(a.get() && b.get() && c.get());
        assertTrue(group.isDisposed());
    }

    @Test
    @DisplayName("add после dispose немедленно отменяет переданный ресурс")
    void addAfterDisposeImmediatelyDisposes() {
        CompositeDisposable group = new CompositeDisposable();
        group.dispose();

        AtomicBoolean late = new AtomicBoolean(false);
        group.add(flag(late));

        assertTrue(late.get());
    }

    @Test
    @DisplayName("isDisposed отражает состояние")
    void isDisposedReflectsState() {
        CompositeDisposable group = new CompositeDisposable();
        assertFalse(group.isDisposed());
        group.dispose();
        assertTrue(group.isDisposed());
    }
}
