package com.rxjava.schedulers;

import java.util.concurrent.ExecutorService;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Базовый класс планировщиков с общей логикой execute/shutdown.
 */
public abstract class AbstractScheduler implements Scheduler {

    protected final ExecutorService executor;

    protected AbstractScheduler(ExecutorService executor) {
        this.executor = executor;
    }

    protected static ThreadFactory newThreadFactory(String prefix) {
        AtomicInteger counter = new AtomicInteger(1);
        return r -> new Thread(r, prefix + counter.getAndIncrement());
    }

    @Override
    public void execute(Runnable task) {
        executor.execute(task);
    }

    @Override
    public void shutdown() {
        executor.shutdown();
    }
}
