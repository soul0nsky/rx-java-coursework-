package ru.mifi.rxjava;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

@DisplayName("Оператор map")
class MapTest {

    @Test
    @DisplayName("преобразует каждый элемент")
    void transformsEachItem() {
        RecordingObserver<Integer> obs = new RecordingObserver<>();
        Observable.just(1, 2, 3).map(n -> n * 10).subscribe(obs);

        assertEquals(List.of(10, 20, 30), obs.values());
        assertTrue(obs.isCompleted());
    }

    @Test
    @DisplayName("меняет тип элемента")
    void changesElementType() {
        RecordingObserver<String> obs = new RecordingObserver<>();
        Observable.just(1, 2).map(n -> "n=" + n).subscribe(obs);

        assertEquals(List.of("n=1", "n=2"), obs.values());
    }

    @Test
    @DisplayName("две map подряд применяются по очереди")
    void chainedMaps() {
        RecordingObserver<Integer> obs = new RecordingObserver<>();
        Observable.just(1, 2, 3).map(n -> n + 1).map(n -> n * 2).subscribe(obs);

        assertEquals(List.of(4, 6, 8), obs.values());
    }

    @Test
    @DisplayName("исключение в mapper уходит в onError, а не наружу")
    void mapperExceptionBecomesOnError() {
        RecordingObserver<Integer> obs = new RecordingObserver<>();
        Observable.just(2, 1, 0, 4)
                .map(n -> 10 / n)
                .subscribe(obs);

        assertEquals(List.of(5, 10), obs.values());
        assertNotNull(obs.error());
        assertTrue(obs.error() instanceof ArithmeticException);
    }

    @Test
    @DisplayName("после ошибки в map элементы больше не приходят")
    void noItemsAfterMapError() {
        RecordingObserver<Integer> obs = new RecordingObserver<>();
        Observable.just(1, 0, 2)
                .map(n -> 5 / n)
                .map(n -> n + 100)
                .subscribe(obs);

        assertEquals(List.of(105), obs.values());
        assertNotNull(obs.error());
    }
}
