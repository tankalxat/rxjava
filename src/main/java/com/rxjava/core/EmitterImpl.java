package com.rxjava.core;

import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Потокобезопасная реализация {@link Emitter}.
 * Гарантирует контракт: после onComplete/onError никаких onNext.
 */
public class EmitterImpl<T> implements Emitter<T> {

    private final Observer<T> observer;
    private final Disposable disposable;
    private final AtomicBoolean done = new AtomicBoolean(false);

    public EmitterImpl(Observer<T> observer, Disposable disposable) {
        this.observer = observer;
        this.disposable = disposable;
    }

    @Override
    public void onNext(T item) {
        if (isDisposed() || done.get()) {
            return;
        }

        observer.onNext(item);
    }

    @Override
    public void onError(Throwable t) {
        if (done.compareAndSet(false, true)) {
            try {
                observer.onError(t);
            } finally {
                dispose();
            }
        }
    }

    @Override
    public void onComplete() {
        if (done.compareAndSet(false, true)) {
            try {
                observer.onComplete();
            } finally {
                dispose();
            }
        }
    }

    @Override
    public void dispose() {
        disposable.dispose();
    }

    @Override
    public boolean isDisposed() {
        return disposable.isDisposed();
    }
}
