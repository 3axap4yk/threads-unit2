package com.zstep.rxjava;

import com.zstep.rxjava.schedulers.ComputationScheduler;
import com.zstep.rxjava.schedulers.IOThreadScheduler;
import com.zstep.rxjava.schedulers.SingleThreadScheduler;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.*;

public class RxJavaTest {

    // --- Базовые операторы ---

    @Test
    void testMapOperator() throws InterruptedException {
        List<String> results = new ArrayList<>();
        CountDownLatch latch = new CountDownLatch(1);

        Observable.just(1, 2, 3)
                .map(x -> x * 2)
                .map(String::valueOf)
                .subscribe(new Observer<String>() {
                    public void onNext(String item) { results.add(item); }
                    public void onError(Throwable t) { fail(t.getMessage()); }
                    public void onComplete() { latch.countDown(); }
                });

        latch.await(1, TimeUnit.SECONDS);
        assertEquals(List.of("2", "4", "6"), results);
    }

    @Test
    void testFilterOperator() throws InterruptedException {
        List<Integer> results = new ArrayList<>();
        CountDownLatch latch = new CountDownLatch(1);

        Observable.just(1, 2, 3, 4, 5)
                .filter(x -> x % 2 == 0)
                .subscribe(new Observer<Integer>() {
                    public void onNext(Integer item) { results.add(item); }
                    public void onError(Throwable t) { fail(t.getMessage()); }
                    public void onComplete() { latch.countDown(); }
                });

        latch.await(1, TimeUnit.SECONDS);
        assertEquals(List.of(2, 4), results);
    }

    // --- FlatMap ---

    @Test
    void testFlatMapOperator() throws InterruptedException {
        List<String> results = new ArrayList<>();
        CountDownLatch latch = new CountDownLatch(1);

        // Для каждого числа создаем новый Observable с двумя строками
        Observable.just(1, 2)
                .flatMap(x -> Observable.just("A" + x, "B" + x))
                .subscribe(new Observer<String>() {
                    public void onNext(String item) { results.add(item); }
                    public void onError(Throwable t) { fail(t.getMessage()); }
                    public void onComplete() { latch.countDown(); }
                });

        latch.await(1, TimeUnit.SECONDS);
        assertTrue(results.contains("A1"));
        assertTrue(results.contains("B1"));
        assertTrue(results.contains("A2"));
        assertTrue(results.contains("B2"));
        assertEquals(4, results.size());
    }

    // --- Schedulers & Threading ---

    @Test
    void testSubscribeOnIO() throws InterruptedException {
        String[] threadName = new String[1];
        CountDownLatch latch = new CountDownLatch(1);

        Observable.just("test")
                .subscribeOn(new IOThreadScheduler())
                .subscribe(new Observer<String>() {
                    public void onNext(String item) { threadName[0] = Thread.currentThread().getName(); }
                    public void onError(Throwable t) { fail(t.getMessage()); }
                    public void onComplete() { latch.countDown(); }
                });

        latch.await(1, TimeUnit.SECONDS);
        assertNotNull(threadName[0]);
        assertTrue(threadName[0].startsWith("Rx-IO-"));
    }

    @Test
    void testObserveOnComputation() throws InterruptedException {
        String[] observeThread = new String[1];
        CountDownLatch latch = new CountDownLatch(1);

        Observable.just("data")
                .observeOn(new ComputationScheduler()) // Обработка в Computation
                .subscribe(new Observer<String>() {
                    public void onNext(String item) { observeThread[0] = Thread.currentThread().getName(); }
                    public void onError(Throwable t) { fail(t.getMessage()); }
                    public void onComplete() { latch.countDown(); }
                });

        latch.await(1, TimeUnit.SECONDS);

        // Проверка, что observeOn сработал и поток сменился на Computation
        assertNotNull(observeThread[0]);
        assertTrue(observeThread[0].startsWith("Rx-Computation-"));
    }

    @Test
    void testSingleThreadScheduler() throws InterruptedException {
        List<String> threads = new ArrayList<>();
        CountDownLatch latch = new CountDownLatch(1);

        Observable.just(1, 2, 3)
                .subscribeOn(new SingleThreadScheduler())
                .subscribe(new Observer<Integer>() {
                    public void onNext(Integer item) { threads.add(Thread.currentThread().getName()); }
                    public void onError(Throwable t) { fail(t.getMessage()); }
                    public void onComplete() { latch.countDown(); }
                });

        latch.await(1, TimeUnit.SECONDS);
        assertEquals(3, threads.size());
        assertEquals(threads.get(0), threads.get(1));
        assertEquals(threads.get(1), threads.get(2));
    }

    // --- Error Handling ---

    @Test
    void testOnErrorHandling() throws InterruptedException {
        CountDownLatch latch = new CountDownLatch(1);
        AtomicReference<Throwable> errorRef = new AtomicReference<>();

        Observable.create((Observable.SubscribeFunction<Object>) observer -> {
            observer.onNext(1);
            observer.onError(new RuntimeException("Test Error"));
        }).subscribe(new Observer<Object>() {
            public void onNext(Object item) {}
            public void onError(Throwable t) {
                errorRef.set(t);
                latch.countDown();
            }
            public void onComplete() { fail("Should not complete"); }
        });

        latch.await(1, TimeUnit.SECONDS);
        assertNotNull(errorRef.get());
        assertEquals("Test Error", errorRef.get().getMessage());
    }

    // --- Dispose Fix ---

    @Test
    void testDispose() throws InterruptedException {
        List<Integer> results = new ArrayList<>();
        AtomicReference<Disposable> disposableRef = new AtomicReference<>();

        Disposable disposable = Observable.just(1, 2, 3, 4, 5)
                .subscribe(new Observer<Integer>() {
                    public void onNext(Integer item) {
                        results.add(item);
                        if (item == 2) {
                            disposableRef.get().dispose();
                        }
                    }
                    public void onError(Throwable t) {}
                    public void onComplete() {}
                });

        disposableRef.set(disposable);

        assertEquals(List.of(1, 2), results);
    }
}