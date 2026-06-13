package ru.mifi.rxjava;

import ru.mifi.rxjava.internal.CompositeDisposable;
import ru.mifi.rxjava.internal.FilterObserver;
import ru.mifi.rxjava.internal.FlatMapObserver;
import ru.mifi.rxjava.internal.LambdaObserver;
import ru.mifi.rxjava.internal.MapObserver;
import ru.mifi.rxjava.internal.ObserveOnObserver;
import ru.mifi.rxjava.internal.SafeEmitter;
import ru.mifi.rxjava.schedulers.Scheduler;

import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Predicate;

/**
 * Холодный источник реактивного потока.
 * <p>
 * Observable хранит лишь <i>описание</i> того, как порождать элементы, — сама
 * работа не начинается до вызова {@link #subscribe(Observer)}. Операторы
 * ({@code map}, {@code filter}, {@code flatMap}, {@code observeOn} и др.) не
 * вычисляют ничего сразу: каждый возвращает новый Observable, который при
 * подписке оборачивает предыдущий. Так выстраивается цепочка декораторов, по
 * которой при подписке сигналы идут сверху вниз.
 *
 * @param <T> тип элементов потока
 */
public final class Observable<T> {

    private final ObservableOnSubscribe<T> onSubscribe;

    private Observable(ObservableOnSubscribe<T> onSubscribe) {
        this.onSubscribe = onSubscribe;
    }

    // ----------------------------------------------------------------------
    // Фабрики
    // ----------------------------------------------------------------------

    /** Базовая фабрика: поток описывается переданной функцией-источником. */
    public static <T> Observable<T> create(ObservableOnSubscribe<T> source) {
        return new Observable<>(source);
    }

    /** Поток из перечисленных элементов, затем onComplete. */
    @SafeVarargs
    public static <T> Observable<T> just(T... items) {
        return create(emitter -> {
            for (T item : items) {
                if (emitter.isDisposed()) {
                    return;
                }
                emitter.onNext(item);
            }
            emitter.onComplete();
        });
    }

    /** Поток из элементов любого Iterable, затем onComplete. */
    public static <T> Observable<T> fromIterable(Iterable<? extends T> items) {
        return create(emitter -> {
            for (T item : items) {
                if (emitter.isDisposed()) {
                    return;
                }
                emitter.onNext(item);
            }
            emitter.onComplete();
        });
    }

    /** Пустой поток: сразу onComplete без единого элемента. */
    public static <T> Observable<T> empty() {
        return create(Observer::onComplete);
    }

    /** Поток, который сразу завершается ошибкой. */
    public static <T> Observable<T> error(Throwable error) {
        return create(emitter -> emitter.onError(error));
    }

    /**
     * Поток, который никогда ничего не присылает и не завершается. Полезен для
     * проверки отмены: подписка остаётся «живой», пока её не отменят явно.
     */
    public static <T> Observable<T> never() {
        return create(emitter -> { });
    }

    /** Последовательность из {@code count} целых, начиная со {@code start}. */
    public static Observable<Integer> range(int start, int count) {
        if (count < 0) {
            throw new IllegalArgumentException("count >= 0 required, was " + count);
        }
        return create(emitter -> {
            for (int i = 0; i < count; i++) {
                if (emitter.isDisposed()) {
                    return;
                }
                emitter.onNext(start + i);
            }
            emitter.onComplete();
        });
    }

    // ----------------------------------------------------------------------
    // Подписка
    // ----------------------------------------------------------------------

    /**
     * Запускает источник и доставляет его сигналы подписчику. Возвращает
     * {@link Disposable}, через который подписку можно отменить. Исключения,
     * вырвавшиеся из источника, превращаются в {@code onError}.
     * <p>
     * Если подписчик сам является {@link Emitter} (типичный случай внутри
     * цепочки операторов), создаваемый {@link SafeEmitter} тут же регистрируется
     * как его upstream — это обеспечивает каскадную отмену даже для источников,
     * которые блокируются и никогда не возвращают управление.
     */
    public Disposable subscribe(Observer<? super T> observer) {
        SafeEmitter<T> emitter = new SafeEmitter<>(observer);
        if (observer instanceof Emitter<?> downstream) {
            downstream.setDisposable(emitter);
        }
        try {
            onSubscribe.subscribe(emitter);
        } catch (Throwable t) {
            emitter.onError(t);
        }
        return emitter;
    }

    /** Удобная подписка только на элементы. */
    public Disposable subscribe(Consumer<? super T> onNext) {
        return subscribe(new LambdaObserver<>(onNext, defaultErrorHandler(), () -> { }));
    }

    /** Удобная подписка на элементы и ошибки. */
    public Disposable subscribe(Consumer<? super T> onNext, Consumer<? super Throwable> onError) {
        return subscribe(new LambdaObserver<>(onNext, onError, () -> { }));
    }

    /** Удобная подписка на все три сигнала. */
    public Disposable subscribe(Consumer<? super T> onNext,
                                Consumer<? super Throwable> onError,
                                Runnable onComplete) {
        return subscribe(new LambdaObserver<>(onNext, onError, onComplete));
    }

    // ----------------------------------------------------------------------
    // Операторы преобразования
    // ----------------------------------------------------------------------

    /** Преобразует каждый элемент функцией {@code mapper}. */
    public <R> Observable<R> map(Function<? super T, ? extends R> mapper) {
        return create(downstream -> {
            Disposable upstream = subscribe(new MapObserver<>(downstream, mapper));
            downstream.setDisposable(upstream);
        });
    }

    /** Пропускает только элементы, удовлетворяющие предикату. */
    public Observable<T> filter(Predicate<? super T> predicate) {
        return create(downstream -> {
            Disposable upstream = subscribe(new FilterObserver<>(downstream, predicate));
            downstream.setDisposable(upstream);
        });
    }

    /**
     * Превращает каждый элемент в новый Observable и сливает их элементы в один
     * поток. Внутренние потоки могут работать параллельно; их элементы
     * перемежаются в порядке поступления.
     */
    public <R> Observable<R> flatMap(Function<? super T, ? extends Observable<R>> mapper) {
        return create(downstream -> {
            CompositeDisposable group = new CompositeDisposable();
            downstream.setDisposable(group);
            FlatMapObserver<T, R> observer = new FlatMapObserver<>(downstream, mapper, group);
            group.add(subscribe(observer));
        });
    }

    // ----------------------------------------------------------------------
    // Управление потоками выполнения
    // ----------------------------------------------------------------------

    /**
     * Переносит запуск источника в поток планировщика. Действует «вверх по
     * цепочке»: при нескольких {@code subscribeOn} реальный эффект имеет только
     * самый верхний (ближайший к источнику).
     */
    public Observable<T> subscribeOn(Scheduler scheduler) {
        return create(emitter -> scheduler.execute(() -> {
            if (emitter.isDisposed()) {
                return;
            }
            Disposable upstream = subscribe(emitter);
            emitter.setDisposable(upstream);
        }));
    }

    /**
     * Переносит доставку сигналов (и работу всех нижестоящих операторов) в поток
     * планировщика. Действует «вниз по цепочке» и может применяться несколько раз.
     */
    public Observable<T> observeOn(Scheduler scheduler) {
        return create(downstream -> {
            Disposable upstream = subscribe(new ObserveOnObserver<>(downstream, scheduler));
            downstream.setDisposable(upstream);
        });
    }

    private static Consumer<Throwable> defaultErrorHandler() {
        return error -> {
            System.err.println("[Observable] необработанная ошибка: " + error);
            error.printStackTrace();
        };
    }
}
