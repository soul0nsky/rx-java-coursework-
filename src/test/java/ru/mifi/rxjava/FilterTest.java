package ru.mifi.rxjava;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

@DisplayName("Оператор filter")
class FilterTest {

    @Test
    @DisplayName("оставляет только подходящие элементы")
    void keepsMatchingItems() {
        RecordingObserver<Integer> obs = new RecordingObserver<>();
        Observable.range(1, 6).filter(n -> n % 2 == 0).subscribe(obs);

        assertEquals(List.of(2, 4, 6), obs.values());
        assertTrue(obs.isCompleted());
    }

    @Test
    @DisplayName("если подходят все — проходят все")
    void allMatch() {
        RecordingObserver<Integer> obs = new RecordingObserver<>();
        Observable.just(2, 4, 6).filter(n -> n % 2 == 0).subscribe(obs);

        assertEquals(List.of(2, 4, 6), obs.values());
    }

    @Test
    @DisplayName("если не подходит никто — пустой результат, но onComplete есть")
    void noneMatchStillCompletes() {
        RecordingObserver<Integer> obs = new RecordingObserver<>();
        Observable.just(1, 3, 5).filter(n -> n % 2 == 0).subscribe(obs);

        assertTrue(obs.values().isEmpty());
        assertTrue(obs.isCompleted());
    }

    @Test
    @DisplayName("исключение в предикате уходит в onError")
    void predicateExceptionBecomesOnError() {
        RecordingObserver<Integer> obs = new RecordingObserver<>();
        Observable.just(4, 2, 0)
                .filter(n -> 100 / n > 10)   // 100/0 → ArithmeticException
                .subscribe(obs);

        assertNotNull(obs.error());
        assertTrue(obs.error() instanceof ArithmeticException);
    }
}
