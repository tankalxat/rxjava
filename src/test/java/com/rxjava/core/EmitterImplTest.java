package com.rxjava.core;

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class EmitterImplTest {

    @Test
    void onNext_deliversItems() {
        List<String> items = new ArrayList<>();
        DisposableImpl disposable = new DisposableImpl();

        EmitterImpl<String> emitter = new EmitterImpl<>(new Observer<>() {
            @Override
            public void onNext(String item) {
                items.add(item);
            }

            @Override
            public void onError(Throwable t) {
            }

            @Override
            public void onComplete() {
            }
        }, disposable);

        emitter.onNext("A");
        emitter.onNext("B");

        assertEquals(List.of("A", "B"), items);
    }

    @Test
    void onComplete_preventsSubsequentOnNext() {
        List<String> items = new ArrayList<>();
        DisposableImpl disposable = new DisposableImpl();

        EmitterImpl<String> emitter = new EmitterImpl<>(new Observer<>() {
            @Override
            public void onNext(String item) {
                items.add(item);
            }

            @Override
            public void onError(Throwable t) {
            }

            @Override
            public void onComplete() {
            }
        }, disposable);

        emitter.onNext("A");
        emitter.onComplete();
        emitter.onNext("B");

        assertEquals(List.of("A"), items);
    }

    @Test
    void onError_preventsSubsequentOnNext() {
        List<String> items = new ArrayList<>();
        DisposableImpl disposable = new DisposableImpl();

        EmitterImpl<String> emitter = new EmitterImpl<>(new Observer<>() {
            @Override
            public void onNext(String item) {
                items.add(item);
            }

            @Override
            public void onError(Throwable t) {
            }

            @Override
            public void onComplete() {
            }
        }, disposable);

        emitter.onNext("A");
        emitter.onError(new RuntimeException("ошибка"));
        emitter.onNext("B");

        assertEquals(List.of("A"), items);
    }

    @Test
    void onComplete_disposesSubscription() {
        DisposableImpl disposable = new DisposableImpl();

        EmitterImpl<String> emitter = new EmitterImpl<>(new Observer<>() {
            @Override
            public void onNext(String item) {
            }

            @Override
            public void onError(Throwable t) {
            }

            @Override
            public void onComplete() {
            }
        }, disposable);

        emitter.onComplete();

        assertTrue(disposable.isDisposed());
    }

    @Test
    void onError_disposesSubscription() {
        DisposableImpl disposable = new DisposableImpl();

        EmitterImpl<String> emitter = new EmitterImpl<>(new Observer<>() {
            @Override
            public void onNext(String item) {
            }

            @Override
            public void onError(Throwable t) {
            }

            @Override
            public void onComplete() {
            }
        }, disposable);

        emitter.onError(new RuntimeException("ошибка"));

        assertTrue(disposable.isDisposed());
    }

    @Test
    void onNext_ignoredAfterDispose() {
        List<String> items = new ArrayList<>();
        DisposableImpl disposable = new DisposableImpl();

        EmitterImpl<String> emitter = new EmitterImpl<>(new Observer<>() {
            @Override
            public void onNext(String item) {
                items.add(item);
            }

            @Override
            public void onError(Throwable t) {
            }

            @Override
            public void onComplete() {
            }
        }, disposable);

        emitter.onNext("A");
        disposable.dispose();
        emitter.onNext("B");

        assertEquals(List.of("A"), items);
    }

    @Test
    void onComplete_calledOnlyOnce() {
        List<String> events = new ArrayList<>();
        DisposableImpl disposable = new DisposableImpl();

        EmitterImpl<String> emitter = new EmitterImpl<>(new Observer<>() {
            @Override
            public void onNext(String item) {
            }

            @Override
            public void onError(Throwable t) {
            }

            @Override
            public void onComplete() {
                events.add("complete");
            }
        }, disposable);

        emitter.onComplete();
        emitter.onComplete();

        assertEquals(1, events.size());
    }

    @Test
    void onError_notCalledAfterOnComplete() {
        List<String> events = new ArrayList<>();
        DisposableImpl disposable = new DisposableImpl();

        EmitterImpl<String> emitter = new EmitterImpl<>(new Observer<>() {
            @Override
            public void onNext(String item) {
            }

            @Override
            public void onError(Throwable t) {
                events.add("error");
            }

            @Override
            public void onComplete() {
                events.add("complete");
            }
        }, disposable);

        emitter.onComplete();
        emitter.onError(new RuntimeException("ошибка"));

        assertEquals(List.of("complete"), events);
    }
}
