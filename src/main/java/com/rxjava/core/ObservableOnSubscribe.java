package com.rxjava.core;

/**
 * Функциональный интерфейс, определяющий логику эмиссии при подписке.
 */
@FunctionalInterface
public interface ObservableOnSubscribe<T> {

    void subscribe(Emitter<T> emitter);
}
