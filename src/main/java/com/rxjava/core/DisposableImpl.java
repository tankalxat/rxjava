package com.rxjava.core;

import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Потокобезопасная реализация {@link Disposable} на основе AtomicBoolean.
 */
public class DisposableImpl implements Disposable {

    private final AtomicBoolean disposed = new AtomicBoolean(false);

    @Override
    public void dispose() {
        disposed.set(true);
    }

    @Override
    public boolean isDisposed() {
        return disposed.get();
    }
}
