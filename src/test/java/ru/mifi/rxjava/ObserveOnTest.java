package ru.mifi.rxjava;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import ru.mifi.rxjava.schedulers.Schedulers;

import java.util.List;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

@DisplayName("observeOn: перенос доставки в поток планировщика")
class ObserveOnTest {

    @Test
    @DisplayName("все onNext приходят в потоке rx-single-1")
    void deliveryMovesToSingleThread() throws InterruptedException {
        RecordingObserver<Integer> obs = new RecordingObserver<>();

        Observable.range(1, 5)
                .subscribeOn(Schedulers.computation())
                .observeOn(Schedulers.single())
                .subscribe(obs);

        assertTrue(obs.await(2000));
        assertEquals(List.of(1, 2, 3, 4, 5), obs.values());
        assertEquals(Set.of("rx-single-1"), Set.copyOf(obs.threads()));
    }

    @Test
    @DisplayName("источник и доставка идут в разных потоках")
    void sourceAndDeliveryOnDifferentThreads() throws InterruptedException {
        RecordingObserver<Integer> obs = new RecordingObserver<>();
        java.util.concurrent.atomic.AtomicReference<String> sourceThread =
                new java.util.concurrent.atomic.AtomicReference<>();

        Observable.<Integer>create(emitter -> {
                    sourceThread.set(Thread.currentThread().getName());
                    emitter.onNext(1);
                    emitter.onComplete();
                })
                .subscribeOn(Schedulers.computation())
                .observeOn(Schedulers.single())
                .subscribe(obs);

        assertTrue(obs.await(2000));
        assertTrue(sourceThread.get().startsWith("rx-computation-"));
        assertEquals("rx-single-1", obs.threads().get(0));
    }

    @Test
    @DisplayName("порядок элементов сохраняется даже на многопоточном io")
    void preservesOrderOnMultiThreadedScheduler() throws InterruptedException {
        RecordingObserver<Integer> obs = new RecordingObserver<>();

        // io — CachedThreadPool (много потоков). Наивная реализация переупорядочила бы;
        // сериализованный слив обязан выдать строгий 0..199.
        Observable.range(0, 200)
                .observeOn(Schedulers.io())
                .subscribe(obs);

        assertTrue(obs.await(2000));
        List<Integer> expected = new java.util.ArrayList<>();
        for (int i = 0; i < 200; i++) {
            expected.add(i);
        }
        assertEquals(expected, obs.values());
        assertTrue(obs.isCompleted());
    }

    @Test
    @DisplayName("ошибка тоже доставляется через планировщик observeOn")
    void errorDeliveredThroughScheduler() throws InterruptedException {
        RecordingObserver<Integer> obs = new RecordingObserver<>();
        RuntimeException boom = new RuntimeException("async-boom");

        Observable.<Integer>error(boom)
                .observeOn(Schedulers.single())
                .subscribe(obs);

        assertTrue(obs.await(2000));
        assertNotNull(obs.error());
        assertEquals("async-boom", obs.error().getMessage());
    }
}
