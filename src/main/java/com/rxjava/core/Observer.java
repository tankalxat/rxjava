package com.rxjava.core;

/**
 * Наблюдатель реактивного потока.
 */
public interface Observer<T> {

    void onNext(T item);

    void onError(Throwable t);

    void onComplete();
}
