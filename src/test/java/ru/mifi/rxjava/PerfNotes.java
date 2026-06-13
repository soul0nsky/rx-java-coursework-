package ru.mifi.rxjava;

import ru.mifi.rxjava.schedulers.Scheduler;
import ru.mifi.rxjava.schedulers.Schedulers;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Ручной набор замеров для раздела "Анализ производительности" в README.
 * Это не unit-тест (нет JUnit, не запускается в mvn test). Запуск вручную:
 *
 *   mvn test-compile
 *   java -cp target/test-classes:target/classes ru.mifi.rxjava.PerfNotes
 *
 * Методика простая: прогрев JIT, затем замер System.nanoTime по одному прогону
 * на сценарий. Цифры иллюстративные и зависят от машины, но порядок величин и
 * соотношения между подходами воспроизводимы.
 */
public final class PerfNotes {

    public static void main(String[] args) throws InterruptedException {
        System.out.println("cores=" + Runtime.getRuntime().availableProcessors()
                + ", java=" + System.getProperty("java.version"));
        System.out.println();

        benchCpuBound();
        benchIoBound();
        benchOrdering();
        benchOperatorOverhead();
    }

    /** Bench 1: CPU-bound нагрузка. single (1 поток) против computation (=ядра). */
    private static void benchCpuBound() throws InterruptedException {
        int tasks = 4_000;
        Runnable warm = PerfNotes::cpuWork;
        for (int i = 0; i < 5_000; i++) warm.run();   // прогрев

        long single = runOnScheduler(Schedulers.single(), tasks);
        long computation = runOnScheduler(Schedulers.computation(), tasks);

        System.out.println("[Bench 1] CPU-bound, " + tasks + " задач (каждая ~цикл sqrt):");
        System.out.printf("  single       : %5d ms%n", single);
        System.out.printf("  computation  : %5d ms   (ускорение x%.2f)%n",
                computation, single / (double) Math.max(1, computation));
        System.out.println();
    }

    /** Bench 2: I/O-bound (sleep). Последовательно против flatMap + subscribeOn(io). */
    private static void benchIoBound() throws InterruptedException {
        int tasks = 12;
        int sleepMs = 50;

        long seqStart = System.nanoTime();
        Observable.range(1, tasks)
                .flatMap(i -> Observable.<Integer>create(e -> {
                    Thread.sleep(sleepMs);     // синхронно => последовательно
                    e.onNext(i);
                    e.onComplete();
                }))
                .subscribe(new RecordingObserver<>());
        long seqMs = (System.nanoTime() - seqStart) / 1_000_000;

        RecordingObserver<Integer> parObs = new RecordingObserver<>();
        long parStart = System.nanoTime();
        Observable.range(1, tasks)
                .flatMap(i -> Observable.<Integer>create(e -> {
                            Thread.sleep(sleepMs);
                            e.onNext(i);
                            e.onComplete();
                        })
                        .subscribeOn(Schedulers.io()))   // каждый inner в своём io-потоке
                .subscribe(parObs);
        parObs.await(10_000);
        long parMs = (System.nanoTime() - parStart) / 1_000_000;

        System.out.println("[Bench 2] I/O-bound, " + tasks + " задач по " + sleepMs + " ms sleep:");
        System.out.printf("  последовательно : %5d ms%n", seqMs);
        System.out.printf("  flatMap+io      : %5d ms   (ускорение x%.2f)%n",
                parMs, seqMs / (double) Math.max(1, parMs));
        System.out.println();
    }

    /** Bench 3: сохранение порядка. Наивная диспетчеризация против observeOn (queue-drain). */
    private static void benchOrdering() throws InterruptedException {
        int n = 5_000;

        // Наивно: каждый элемент - отдельная задача в многопоточный io.
        List<Integer> naive = Collections.synchronizedList(new ArrayList<>());
        CountDownLatch latch = new CountDownLatch(n);
        Scheduler io = Schedulers.io();
        for (int i = 0; i < n; i++) {
            int v = i;
            io.execute(() -> {
                naive.add(v);
                latch.countDown();
            });
        }
        latch.await();
        int naiveMisorder = countMisordered(naive);

        // Наш observeOn: сериализованный слив.
        RecordingObserver<Integer> obs = new RecordingObserver<>();
        Observable.range(0, n).observeOn(Schedulers.io()).subscribe(obs);
        obs.await(10_000);
        int serializedMisorder = countMisordered(obs.values());

        System.out.println("[Bench 3] Порядок " + n + " элементов через io:");
        System.out.println("  наивная диспетчеризация : " + naiveMisorder + " элементов не на своём месте");
        System.out.println("  observeOn (queue-drain) : " + serializedMisorder + " элементов не на своём месте");
        System.out.println();
    }

    /** Bench 4: накладные расходы цепочки filter+map (Decorator). */
    private static void benchOperatorOverhead() {
        int n = 5_000_000;

        // Прогрев.
        for (int w = 0; w < 3; w++) {
            Observable.range(0, 1_000_000).filter(x -> (x & 1) == 0).map(x -> x + 1)
                    .subscribe(new CountingObserver<>());
        }

        CountingObserver<Integer> counter = new CountingObserver<>();
        long start = System.nanoTime();
        Observable.range(0, n).filter(x -> (x & 1) == 0).map(x -> x + 1).subscribe(counter);
        long ms = (System.nanoTime() - start) / 1_000_000;

        double perSec = n / (ms / 1000.0);
        System.out.println("[Bench 4] filter+map над " + n + " элементами:");
        System.out.printf("  время        : %5d ms%n", ms);
        System.out.printf("  пропускная   : %.1f млн элем/с%n", perSec / 1_000_000.0);
        System.out.println("  доставлено   : " + counter.count + " (ожидалось " + (n / 2) + ")");
        System.out.println();
    }

    // --- вспомогательное ---

    private static long runOnScheduler(Scheduler scheduler, int tasks) throws InterruptedException {
        CountDownLatch latch = new CountDownLatch(tasks);
        long start = System.nanoTime();
        for (int i = 0; i < tasks; i++) {
            scheduler.execute(() -> {
                cpuWork();
                latch.countDown();
            });
        }
        latch.await();
        return (System.nanoTime() - start) / 1_000_000;
    }

    private static final AtomicLong SINK = new AtomicLong();

    private static void cpuWork() {
        double acc = 0;
        for (int i = 1; i < 50_000; i++) {
            acc += Math.sqrt(i);
        }
        SINK.addAndGet((long) acc);
    }

    /** Сколько позиций в списке не равны своему индексу (для последовательности 0..n-1). */
    private static int countMisordered(List<Integer> list) {
        int bad = 0;
        for (int i = 0; i < list.size(); i++) {
            if (list.get(i) != i) {
                bad++;
            }
        }
        return bad;
    }

    private static final class CountingObserver<T> implements Observer<T> {
        long count = 0;

        @Override
        public void onNext(T item) {
            count++;
        }

        @Override
        public void onError(Throwable error) {
        }

        @Override
        public void onComplete() {
        }
    }

    private PerfNotes() {
    }
}
