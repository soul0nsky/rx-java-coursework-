package ru.mifi.rxjava;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import ru.mifi.rxjava.schedulers.Schedulers;

import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

@DisplayName("subscribeOn: перенос источника в поток планировщика")
class SubscribeOnTest {

    @Test
    @DisplayName("источник запускается в потоке rx-io-*")
    void sourceRunsInIoThread() throws InterruptedException {
        AtomicReference<String> sourceThread = new AtomicReference<>();
        RecordingObserver<Integer> obs = new RecordingObserver<>();

        Observable.<Integer>create(emitter -> {
                    sourceThread.set(Thread.currentThread().getName());
                    emitter.onNext(1);
                    emitter.onComplete();
                })
                .subscribeOn(Schedulers.io())
                .subscribe(obs);

        assertTrue(obs.await(2000));
        assertTrue(sourceThread.get().startsWith("rx-io-"),
                "источник должен идти в rx-io, а шёл в " + sourceThread.get());
    }

    @Test
    @DisplayName("без observeOn подписчик получает элементы в потоке источника")
    void observerRunsInSourceThreadWithoutObserveOn() throws InterruptedException {
        RecordingObserver<Integer> obs = new RecordingObserver<>();

        Observable.range(1, 3)
                .subscribeOn(Schedulers.io())
                .subscribe(obs);

        assertTrue(obs.await(2000));
        assertTrue(obs.threads().get(0).startsWith("rx-io-"));
    }

    @Test
    @DisplayName("main-поток не блокируется медленным источником")
    void mainThreadNotBlocked() throws InterruptedException {
        RecordingObserver<Integer> obs = new RecordingObserver<>();

        long start = System.nanoTime();
        Observable.<Integer>create(emitter -> {
                    Thread.sleep(300);
                    emitter.onNext(1);
                    emitter.onComplete();
                })
                .subscribeOn(Schedulers.io())
                .subscribe(obs);
        long elapsedMs = (System.nanoTime() - start) / 1_000_000;

        assertTrue(elapsedMs < 200, "subscribe вернулся за " + elapsedMs + "ms — main был заблокирован");
        assertTrue(obs.await(2000));
    }

    @Test
    @DisplayName("subscribeOn(computation) уводит источник в rx-computation-*")
    void subscribeOnComputation() throws InterruptedException {
        AtomicReference<String> sourceThread = new AtomicReference<>();
        AtomicLong ignored = new AtomicLong();
        RecordingObserver<Integer> obs = new RecordingObserver<>();

        Observable.<Integer>create(emitter -> {
                    sourceThread.set(Thread.currentThread().getName());
                    ignored.incrementAndGet();
                    emitter.onNext(7);
                    emitter.onComplete();
                })
                .subscribeOn(Schedulers.computation())
                .subscribe(obs);

        assertTrue(obs.await(2000));
        assertTrue(sourceThread.get().startsWith("rx-computation-"));
        assertNotEquals("main", sourceThread.get());
    }

    @Test
    @DisplayName("при нескольких subscribeOn действует верхний (ближайший к источнику)")
    void firstSubscribeOnWins() throws InterruptedException {
        AtomicReference<String> sourceThread = new AtomicReference<>();
        RecordingObserver<Integer> obs = new RecordingObserver<>();

        Observable.<Integer>create(emitter -> {
                    sourceThread.set(Thread.currentThread().getName());
                    emitter.onNext(1);
                    emitter.onComplete();
                })
                .subscribeOn(Schedulers.io())          // верхний — должен победить
                .subscribeOn(Schedulers.computation())  // нижний — фактически не влияет на источник
                .subscribe(obs);

        assertTrue(obs.await(2000));
        assertTrue(sourceThread.get().startsWith("rx-io-"),
                "источник должен запуститься в rx-io (верхний subscribeOn), а был в " + sourceThread.get());
    }
}
