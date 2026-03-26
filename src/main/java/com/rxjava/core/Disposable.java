package com.rxjava.core;

/**
 * Интерфейс отмены подписки на реактивный поток.
 */
public interface Disposable {

    void dispose();

    boolean isDisposed();
}
