package ru.mifi.rxjava;

import ru.mifi.rxjava.schedulers.Schedulers;

import java.util.List;
import java.util.concurrent.ThreadLocalRandom;

/**
 * Демонстрация возможностей библиотеки. Семь сценариев последовательно
 * показывают разные грани API: фабрики, операторы, переключение потоков,
 * параллельный flatMap, отмену и обработку ошибок.
 * <p>
 * Запуск: {@code mvn exec:java}.
 */
public final class Main {

    public static void main(String[] args) throws InterruptedException {
        scenario1_factoriesAndContract();
        scenario2_mapFilterPipeline();
        scenario3_subscribeOnMovesSource();
        scenario4_observeOnSwitchesDelivery();
        scenario5_flatMapParallel();
        scenario6_disposeStopsStream();
        scenario7_errorAndEmpty();

        // Даём фоновым (daemon) потокам договорить перед выходом из main.
        Thread.sleep(300);
        System.out.println("\n=== Демонстрация завершена ===");
    }

    /** Сценарий 1: фабрики just/range/fromIterable и базовый контракт. */
    private static void scenario1_factoriesAndContract() {
        banner("1", "фабрики и контракт onNext*/onComplete");

        Observable.just("alpha", "beta", "gamma")
                .subscribe(printer("just"));

        Observable.range(10, 4)
                .subscribe(printer("range"));

        Observable.fromIterable(List.of(1.5, 2.5, 3.5))
                .subscribe(printer("fromIterable"));
    }

    /** Сценарий 2: цепочка filter -> map -> map (синхронно). */
    private static void scenario2_mapFilterPipeline() {
        banner("2", "filter + map");

        Observable.range(1, 10)
                .filter(n -> n % 2 == 0)
                .map(n -> n * n)
                .map(sq -> "квадрат чётного = " + sq)
                .subscribe(printer("pipeline"));
    }

    /** Сценарий 3: subscribeOn переносит запуск источника в пул io. */
    private static void scenario3_subscribeOnMovesSource() throws InterruptedException {
        banner("3", "subscribeOn — источник уходит с main в rx-io");

        System.out.println("  [main] поток подписки: " + currentThread());

        Observable.<Integer>create(emitter -> {
                    System.out.println("  [источник] работает в: " + currentThread());
                    emitter.onNext(42);
                    emitter.onComplete();
                })
                .subscribeOn(Schedulers.io())
                .subscribe(printer("subscribeOn"));

        Thread.sleep(150);
    }

    /** Сценарий 4: subscribeOn(computation) + observeOn(single) — два разных потока. */
    private static void scenario4_observeOnSwitchesDelivery() throws InterruptedException {
        banner("4", "observeOn — доставка уходит в rx-single");

        Observable.range(1, 3)
                .subscribeOn(Schedulers.computation())
                .map(n -> {
                    System.out.println("  [map] " + n + " в потоке " + currentThread());
                    return n * 100;
                })
                .observeOn(Schedulers.single())
                .subscribe(item ->
                        System.out.println("  [подписчик] " + item + " в потоке " + currentThread()));

        Thread.sleep(300);
    }

    /** Сценарий 5: flatMap с параллельными внутренними потоками на io. */
    private static void scenario5_flatMapParallel() throws InterruptedException {
        banner("5", "flatMap — параллельная загрузка через rx-io");

        Observable.just("user", "order", "invoice")
                .flatMap(resource -> Observable.<String>create(emitter -> {
                            int delay = ThreadLocalRandom.current().nextInt(50, 200);
                            Thread.sleep(delay);
                            emitter.onNext(resource + " загружен за " + delay + "ms ["
                                    + currentThread() + "]");
                            emitter.onComplete();
                        })
                        .subscribeOn(Schedulers.io()))
                .subscribe(printer("flatMap"));

        Thread.sleep(400);
    }

    /** Сценарий 6: dispose останавливает бесконечный источник. */
    private static void scenario6_disposeStopsStream() throws InterruptedException {
        banner("6", "Disposable — отмена бесконечного потока");

        Disposable subscription = Observable.<Long>create(emitter -> {
                    long tick = 0;
                    while (!emitter.isDisposed()) {
                        emitter.onNext(tick++);
                        Thread.sleep(20);
                    }
                    System.out.println("  [источник] заметил отмену, выходим чисто");
                })
                .subscribeOn(Schedulers.io())
                .subscribe(tick -> System.out.println("  [tick] " + tick));

        Thread.sleep(120);
        subscription.dispose();
        System.out.println("  [main] dispose() вызван");
        Thread.sleep(80);
    }

    /** Сценарий 7: ошибка в map и пустой поток. */
    private static void scenario7_errorAndEmpty() {
        banner("7", "обработка ошибок и empty()");

        Observable.just(8, 4, 0, 2)
                .map(n -> 100 / n)          // деление на ноль → onError
                .subscribe(printer("деление"));

        Observable.<String>empty()
                .subscribe(printer("empty"));

        Observable.<String>error(new IllegalStateException("сломалось специально"))
                .subscribe(printer("error"));
    }

    // -------------------- вспомогательные методы --------------------

    private static <T> Observer<T> printer(String tag) {
        return new Observer<>() {
            @Override
            public void onNext(T item) {
                System.out.println("  [" + tag + "] -> " + item);
            }

            @Override
            public void onError(Throwable error) {
                System.out.println("  [" + tag + "] ОШИБКА: " + error.getMessage());
            }

            @Override
            public void onComplete() {
                System.out.println("  [" + tag + "] завершено");
            }
        };
    }

    private static String currentThread() {
        return Thread.currentThread().getName();
    }

    private static void banner(String number, String title) {
        System.out.println("\n=== Сценарий " + number + ": " + title + " ===");
    }

    private Main() {
    }
}
