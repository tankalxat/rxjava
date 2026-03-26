package com.rxjava.schedulers;

import java.util.concurrent.Executors;

/**
 * Планировщик для I/O-bound задач (сеть, файлы, БД).
 * Использует CachedThreadPool — потоки создаются по запросу и переиспользуются.
 */
public class IOThreadScheduler extends AbstractScheduler {

    public IOThreadScheduler() {
        super(Executors.newCachedThreadPool(newThreadFactory("RxIO-")));
    }
}
