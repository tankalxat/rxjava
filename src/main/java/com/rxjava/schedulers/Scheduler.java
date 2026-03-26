package com.rxjava.schedulers;

/**
 * Интерфейс планировщика для управления потоками выполнения.
 */
public interface Scheduler {

    void execute(Runnable task);

    void shutdown();
}
