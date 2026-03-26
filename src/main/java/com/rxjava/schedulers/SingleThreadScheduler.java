package com.rxjava.schedulers;

import java.util.concurrent.Executors;

/**
 * Планировщик с единственным потоком для последовательного выполнения задач.
 * Аналог Schedulers.single() в RxJava.
 */
public class SingleThreadScheduler extends AbstractScheduler {

    public SingleThreadScheduler() {
        super(Executors.newSingleThreadExecutor(newThreadFactory("RxSingle-")));
    }
}
