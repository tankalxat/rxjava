package com.rxjava.schedulers;

import com.rxjava.core.Observable;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class SchedulerTest {

    private final List<Scheduler> schedulers = new ArrayList<>();

    @AfterEach
    void shutdownAll() {
        schedulers.forEach(Scheduler::shutdown);
    }

    private <T extends Scheduler> T track(T scheduler) {
        schedulers.add(scheduler);
        return scheduler;
    }

    @Test
    void ioScheduler_executesTask() throws InterruptedException {
        IOThreadScheduler scheduler = track(new IOThreadScheduler());
        CountDownLatch latch = new CountDownLatch(1);
        AtomicReference<String> threadName = new AtomicReference<>();

        scheduler.execute(() -> {
            threadName.set(Thread.currentThread().getName());
            latch.countDown();
        });

        assertTrue(latch.await(2, TimeUnit.SECONDS));
        assertTrue(threadName.get().startsWith("RxIO-"));
    }

    @Test
    void computationScheduler_executesTask() throws InterruptedException {
        ComputationScheduler scheduler = track(new ComputationScheduler());
        CountDownLatch latch = new CountDownLatch(1);
        AtomicReference<String> threadName = new AtomicReference<>();

        scheduler.execute(() -> {
            threadName.set(Thread.currentThread().getName());
            latch.countDown();
        });

        assertTrue(latch.await(2, TimeUnit.SECONDS));
        assertTrue(threadName.get().startsWith("RxComputation-"));
    }

    @Test
    void singleScheduler_executesSequentially() throws InterruptedException {
        SingleThreadScheduler scheduler = track(new SingleThreadScheduler());
        List<Integer> result = Collections.synchronizedList(new ArrayList<>());
        CountDownLatch latch = new CountDownLatch(3);

        for (int i = 1; i <= 3; i++) {
            int val = i;
            scheduler.execute(() -> {
                result.add(val);
                latch.countDown();
            });
        }

        assertTrue(latch.await(2, TimeUnit.SECONDS));
        assertEquals(List.of(1, 2, 3), result);
    }

    @Test
    void singleScheduler_usesOneThread() throws InterruptedException {
        SingleThreadScheduler scheduler = track(new SingleThreadScheduler());
        List<String> threads = Collections.synchronizedList(new ArrayList<>());
        CountDownLatch latch = new CountDownLatch(3);

        for (int i = 0; i < 3; i++) {
            scheduler.execute(() -> {
                threads.add(Thread.currentThread().getName());
                latch.countDown();
            });
        }

        assertTrue(latch.await(2, TimeUnit.SECONDS));
        assertEquals(1, threads.stream().distinct().count());
    }

    @Test
    void subscribeOn_executesOnSchedulerThread() throws InterruptedException {
        IOThreadScheduler scheduler = track(new IOThreadScheduler());
        CountDownLatch latch = new CountDownLatch(1);
        AtomicReference<String> threadName = new AtomicReference<>();

        Observable.just(1)
                .subscribeOn(scheduler)
                .subscribe(
                        item -> {
                            threadName.set(Thread.currentThread().getName());
                            latch.countDown();
                        },
                        error -> latch.countDown()
                );

        assertTrue(latch.await(2, TimeUnit.SECONDS));
        assertTrue(threadName.get().startsWith("RxIO-"));
    }

    @Test
    void observeOn_switchesObservationThread() throws InterruptedException {
        SingleThreadScheduler scheduler = track(new SingleThreadScheduler());
        CountDownLatch latch = new CountDownLatch(1);
        AtomicReference<String> threadName = new AtomicReference<>();

        Observable.just(1)
                .observeOn(scheduler)
                .subscribe(
                        item -> {
                            threadName.set(Thread.currentThread().getName());
                            latch.countDown();
                        },
                        error -> latch.countDown()
                );

        assertTrue(latch.await(2, TimeUnit.SECONDS));
        assertTrue(threadName.get().startsWith("RxSingle-"));
    }

    @Test
    void observeOn_preservesOrder() throws InterruptedException {
        SingleThreadScheduler scheduler = track(new SingleThreadScheduler());
        List<Integer> result = Collections.synchronizedList(new ArrayList<>());
        CountDownLatch latch = new CountDownLatch(1);

        Observable.just(1, 2, 3, 4, 5)
                .observeOn(scheduler)
                .subscribe(
                        result::add,
                        error -> latch.countDown(),
                        latch::countDown
                );

        assertTrue(latch.await(2, TimeUnit.SECONDS));
        assertEquals(List.of(1, 2, 3, 4, 5), result);
    }

    @Test
    void subscribeOn_and_observeOn_together() throws InterruptedException {
        IOThreadScheduler ioScheduler = track(new IOThreadScheduler());
        SingleThreadScheduler singleScheduler = track(new SingleThreadScheduler());
        CountDownLatch latch = new CountDownLatch(1);
        AtomicReference<String> subscribeThread = new AtomicReference<>();
        AtomicReference<String> observeThread = new AtomicReference<>();

        Observable.<Integer>create(emitter -> {
                    subscribeThread.set(Thread.currentThread().getName());
                    emitter.onNext(1);
                    emitter.onComplete();
                })
                .subscribeOn(ioScheduler)
                .observeOn(singleScheduler)
                .subscribe(
                        item -> {
                            observeThread.set(Thread.currentThread().getName());
                            latch.countDown();
                        },
                        error -> latch.countDown()
                );

        assertTrue(latch.await(2, TimeUnit.SECONDS));
        assertTrue(subscribeThread.get().startsWith("RxIO-"));
        assertTrue(observeThread.get().startsWith("RxSingle-"));
    }

    @Test
    void shutdown_preventsNewTasks() {
        SingleThreadScheduler scheduler = new SingleThreadScheduler();
        scheduler.shutdown();

        assertThrows(Exception.class, () -> scheduler.execute(() -> {
        }));
    }
}
