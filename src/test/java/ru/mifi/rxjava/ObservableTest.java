package ru.mifi.rxjava;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

@DisplayName("Observable: фабрики и базовый контракт")
class ObservableTest {

    @Test
    @DisplayName("just выдаёт все элементы и затем onComplete")
    void justEmitsEverythingThenCompletes() {
        RecordingObserver<Integer> obs = new RecordingObserver<>();
        Observable.just(1, 2, 3).subscribe(obs);

        assertEquals(List.of(1, 2, 3), obs.values());
        assertTrue(obs.isCompleted());
    }

    @Test
    @DisplayName("create с ручным источником доставляет элементы по порядку")
    void createDeliversItemsInOrder() {
        RecordingObserver<String> obs = new RecordingObserver<>();
        Observable.<String>create(emitter -> {
            emitter.onNext("x");
            emitter.onNext("y");
            emitter.onComplete();
        }).subscribe(obs);

        assertEquals(List.of("x", "y"), obs.values());
        assertTrue(obs.isCompleted());
    }

    @Test
    @DisplayName("fromIterable перебирает всю коллекцию")
    void fromIterableEmitsAll() {
        RecordingObserver<String> obs = new RecordingObserver<>();
        Observable.fromIterable(List.of("a", "b", "c")).subscribe(obs);

        assertEquals(List.of("a", "b", "c"), obs.values());
        assertTrue(obs.isCompleted());
    }

    @Test
    @DisplayName("range выдаёт ровно count элементов")
    void rangeEmitsExactCount() {
        RecordingObserver<Integer> obs = new RecordingObserver<>();
        Observable.range(5, 3).subscribe(obs);

        assertEquals(List.of(5, 6, 7), obs.values());
    }

    @Test
    @DisplayName("empty сразу завершается без элементов")
    void emptyCompletesWithoutItems() {
        RecordingObserver<Object> obs = new RecordingObserver<>();
        Observable.empty().subscribe(obs);

        assertTrue(obs.values().isEmpty());
        assertTrue(obs.isCompleted());
    }

    @Test
    @DisplayName("error сразу отдаёт ту же ошибку и не завершается успешно")
    void errorEmitsGivenThrowable() {
        RuntimeException boom = new RuntimeException("boom");
        RecordingObserver<Object> obs = new RecordingObserver<>();
        Observable.error(boom).subscribe(obs);

        assertSame(boom, obs.error());
        assertFalse(obs.isCompleted());
        assertTrue(obs.values().isEmpty());
    }

    @Test
    @DisplayName("второй onComplete от источника игнорируется (exactly-once)")
    void secondTerminalSignalIgnored() {
        RecordingObserver<Integer> obs = new RecordingObserver<>();
        Observable.<Integer>create(emitter -> {
            emitter.onNext(1);
            emitter.onComplete();
            emitter.onComplete();   // нарушение контракта — должно отсечься
        }).subscribe(obs);

        assertEquals(List.of(1), obs.values());
        assertEquals(1, obs.completionCount());
    }

    @Test
    @DisplayName("onNext после onComplete отбрасывается")
    void itemsAfterCompleteDropped() {
        RecordingObserver<Integer> obs = new RecordingObserver<>();
        Observable.<Integer>create(emitter -> {
            emitter.onNext(1);
            emitter.onComplete();
            emitter.onNext(2);      // уже после завершения
        }).subscribe(obs);

        assertEquals(List.of(1), obs.values());
    }

    @Test
    @DisplayName("subscribe возвращает Disposable, помеченный disposed после завершения")
    void subscribeReturnsDisposedHandleAfterComplete() {
        Disposable d = Observable.just(1).subscribe(v -> { });
        assertTrue(d.isDisposed());
    }

    @Test
    @DisplayName("лямбда-перегрузка subscribe(onNext, onError, onComplete) вызывает все три")
    void lambdaSubscribeInvokesAllThree() {
        List<Integer> received = new java.util.ArrayList<>();
        boolean[] completed = {false};

        Observable.just(1, 2, 3).subscribe(
                received::add,
                err -> { throw new AssertionError("ошибки быть не должно", err); },
                () -> completed[0] = true);

        assertEquals(List.of(1, 2, 3), received);
        assertTrue(completed[0]);
    }
}
