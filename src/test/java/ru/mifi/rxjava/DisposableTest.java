package ru.mifi.rxjava;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

@DisplayName("Disposable: отмена подписки")
class DisposableTest {

    @Test
    @DisplayName("dispose останавливает синхронный цикл эмиссии")
    void disposeStopsSynchronousLoop() {
        AtomicInteger produced = new AtomicInteger(0);
        RecordingObserver<Integer> obs = new RecordingObserver<>();

        // Источник проверяет isDisposed на каждой итерации; downstream рвём после 5-го.
        Disposable[] handle = new Disposable[1];
        handle[0] = Observable.<Integer>create(emitter -> {
            for (int i = 0; i < 100; i++) {
                if (emitter.isDisposed()) {
                    return;
                }
                emitter.onNext(produced.incrementAndGet());
            }
            emitter.onComplete();
        }).subscribe(new Observer<>() {
            @Override
            public void onNext(Integer item) {
                obs.onNext(item);
                if (item == 5) {
                    handle[0].dispose();
                }
            }

            @Override
            public void onError(Throwable error) {
                obs.onError(error);
            }

            @Override
            public void onComplete() {
                obs.onComplete();
            }
        });

        assertTrue(produced.get() < 100, "эмиссия должна была прерваться, а не дойти до 100");
        assertFalse(obs.isCompleted(), "после dispose поток не должен завершаться onComplete");
    }

    @Test
    @DisplayName("после onComplete подписка считается disposed")
    void disposedAfterComplete() {
        Disposable d = Observable.just(1, 2, 3).subscribe(v -> { });
        assertTrue(d.isDisposed());
    }

    @Test
    @DisplayName("повторный dispose безопасен")
    void doubleDisposeIsSafe() {
        Disposable d = Observable.never().subscribe(v -> { });
        d.dispose();
        d.dispose();   // не должно бросать
        assertTrue(d.isDisposed());
    }

    @Test
    @DisplayName("dispose до завершения помечает подписку отменённой")
    void disposeMarksDisposed() {
        Disposable d = Observable.never().subscribe(v -> { });
        assertFalse(d.isDisposed());
        d.dispose();
        assertTrue(d.isDisposed());
    }
}
