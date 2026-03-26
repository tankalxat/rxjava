package com.rxjava.core;

import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Контейнер для управления несколькими подписками.
 * При dispose() отменяет все добавленные подписки.
 */
public class CompositeDisposable implements Disposable {

    private final CopyOnWriteArrayList<Disposable> disposables = new CopyOnWriteArrayList<>();
    private final AtomicBoolean disposed = new AtomicBoolean(false);

    public void add(Disposable d) {
        disposables.add(d);

        if (disposed.get()) {
            d.dispose();
        }
    }

    @Override
    public void dispose() {

        if (disposed.compareAndSet(false, true)) {

            for (Disposable d : disposables) {
                d.dispose();
            }
        }
    }

    @Override
    public boolean isDisposed() {
        return disposed.get();
    }

    public int size() {
        return disposables.size();
    }
}
