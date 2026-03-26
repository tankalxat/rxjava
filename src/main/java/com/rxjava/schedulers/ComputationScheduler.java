package com.rxjava.schedulers;

import java.util.concurrent.Executors;

/**
 * Планировщик для CPU-bound задач (вычисления).
 * Использует FixedThreadPool с числом потоков = количество доступных процессоров.
 */
public class ComputationScheduler extends AbstractScheduler {

    public ComputationScheduler() {
        super(Executors.newFixedThreadPool(
                Runtime.getRuntime().availableProcessors(),
                newThreadFactory("RxComputation-")
        ));
    }
}
