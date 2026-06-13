package ru.mifi.rxjava.schedulers;

/**
 * Точка доступа к трём стандартным планировщикам. Каждый метод возвращает один
 * и тот же экземпляр на всё время жизни JVM (ленивая инициализация на этапе
 * загрузки класса) — так пулы потоков переиспользуются между всеми потоками
 * данных, как и в настоящей RxJava.
 */
public final class Schedulers {

    private static final Scheduler IO = new IOThreadScheduler();
    private static final Scheduler COMPUTATION = new ComputationScheduler();
    private static final Scheduler SINGLE = new SingleThreadScheduler();

    private Schedulers() {
    }

    /** Пул для блокирующих I/O-операций (CachedThreadPool). */
    public static Scheduler io() {
        return IO;
    }

    /** Пул для вычислений, размер = числу ядер (FixedThreadPool). */
    public static Scheduler computation() {
        return COMPUTATION;
    }

    /** Один поток с последовательным выполнением задач. */
    public static Scheduler single() {
        return SINGLE;
    }
}
