package com.rxjava.core;

/**
 * Эмиттер элементов реактивного потока.
 * Расширяет {@link Disposable}, чтобы source мог проверить состояние подписки.
 */
public interface Emitter<T> extends Disposable {

    void onNext(T item);

    void onError(Throwable t);

    void onComplete();
}
