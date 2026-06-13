package ru.mifi.rxjava;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import ru.mifi.rxjava.schedulers.Schedulers;

import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

@DisplayName("Оператор flatMap")
class FlatMapTest {

    @Test
    @DisplayName("разворачивает каждый элемент в несколько (синхронно)")
    void expandsEachItem() {
        RecordingObserver<Integer> obs = new RecordingObserver<>();

        Observable.just(1, 2, 3)
                .flatMap(n -> Observable.just(n * 10, n * 100))
                .subscribe(obs);

        // Синхронные внутренние потоки идут по очереди, порядок предсказуем.
        assertEquals(List.of(10, 100, 20, 200, 30, 300), obs.values());
        assertTrue(obs.isCompleted());
    }

    @Test
    @DisplayName("асинхронные внутренние потоки все доходят до подписчика")
    void asyncInnersAllArrive() throws InterruptedException {
        RecordingObserver<String> obs = new RecordingObserver<>();

        Observable.just("a", "b", "c", "d")
                .flatMap(s -> Observable.<String>create(emitter -> {
                            Thread.sleep(30);
                            emitter.onNext(s.toUpperCase());
                            emitter.onComplete();
                        })
                        .subscribeOn(Schedulers.io()))
                .subscribe(obs);

        assertTrue(obs.await(2000));
        assertEquals(4, obs.values().size());
        assertTrue(obs.values().containsAll(List.of("A", "B", "C", "D")));
        assertTrue(obs.isCompleted());
    }

    @Test
    @DisplayName("исключение в mapper завершает поток ошибкой")
    void mapperErrorFailsStream() {
        RecordingObserver<Integer> obs = new RecordingObserver<>();
        RuntimeException boom = new RuntimeException("mapper-fail");

        Observable.just(1, 2, 3)
                .<Integer>flatMap(n -> {
                    if (n == 2) {
                        throw boom;
                    }
                    return Observable.just(n);
                })
                .subscribe(obs);

        assertSame(boom, obs.error());
    }

    @Test
    @DisplayName("ошибка внутри inner-Observable пробрасывается вниз")
    void innerErrorPropagates() {
        RecordingObserver<Integer> obs = new RecordingObserver<>();
        RuntimeException boom = new RuntimeException("inner-fail");

        Observable.just(1, 2)
                .flatMap(n -> Observable.<Integer>create(emitter -> {
                    if (n == 2) {
                        emitter.onError(boom);
                    } else {
                        emitter.onNext(n * 100);
                        emitter.onComplete();
                    }
                }))
                .subscribe(obs);

        assertEquals(List.of(100), obs.values());
        assertSame(boom, obs.error());
    }

    @Test
    @DisplayName("dispose сразу после подписки не пускает элементы медленных inner")
    void disposeStopsSlowInners() throws InterruptedException {
        AtomicInteger received = new AtomicInteger(0);

        Disposable subscription = Observable.just(1, 2, 3)
                .flatMap(n -> Observable.<Integer>create(emitter -> {
                            Thread.sleep(500);     // дольше, чем живёт подписка
                            emitter.onNext(n);
                            emitter.onComplete();
                        })
                        .subscribeOn(Schedulers.io()))
                .subscribe(v -> received.incrementAndGet());

        subscription.dispose();   // рвём до того, как inner проснулись
        Thread.sleep(700);

        assertEquals(0, received.get());
    }

    @Test
    @DisplayName("пустые inner-потоки дают пустой результат, но onComplete есть")
    void emptyInnersStillComplete() {
        RecordingObserver<Integer> obs = new RecordingObserver<>();

        Observable.just(1, 2, 3)
                .flatMap(n -> Observable.<Integer>empty())
                .subscribe(obs);

        assertTrue(obs.values().isEmpty());
        assertTrue(obs.isCompleted());
        assertNotNull(obs);
    }
}
