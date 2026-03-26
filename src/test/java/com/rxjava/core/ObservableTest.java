package com.rxjava.core;

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ObservableTest {

    @Test
    void just_emitsAllItems() {
        List<Integer> items = new ArrayList<>();

        Observable.just(1, 2, 3).subscribe(items::add);

        assertEquals(List.of(1, 2, 3), items);
    }

    @Test
    void just_callsOnComplete() {
        AtomicBoolean completed = new AtomicBoolean(false);

        Observable.just(1).subscribe(item -> {
        }, error -> {
        }, () -> completed.set(true));

        assertTrue(completed.get());
    }

    @Test
    void fromIterable_emitsAllItems() {
        List<String> source = List.of("A", "B", "C");
        List<String> result = new ArrayList<>();

        Observable.fromIterable(source).subscribe(result::add);

        assertEquals(source, result);
    }

    @Test
    void empty_completesImmediately() {
        List<Object> items = new ArrayList<>();
        AtomicBoolean completed = new AtomicBoolean(false);

        Observable.empty().subscribe(items::add, error -> {
        }, () -> completed.set(true));

        assertTrue(items.isEmpty());
        assertTrue(completed.get());
    }

    @Test
    void error_callsOnError() {
        RuntimeException expected = new RuntimeException("тестовая ошибка");
        AtomicReference<Throwable> received = new AtomicReference<>();

        Observable.error(expected).subscribe(item -> {
        }, received::set);

        assertSame(expected, received.get());
    }

    @Test
    void create_customSource() {
        List<Integer> items = new ArrayList<>();

        Observable.<Integer>create(emitter -> {
            emitter.onNext(10);
            emitter.onNext(20);
            emitter.onComplete();
        }).subscribe(items::add);

        assertEquals(List.of(10, 20), items);
    }

    @Test
    void create_errorInSource_callsOnError() {
        RuntimeException expected = new RuntimeException("ошибка источника");
        AtomicReference<Throwable> received = new AtomicReference<>();

        Observable.<Integer>create(emitter -> {
            throw expected;
        }).subscribe(item -> {
        }, received::set);

        assertSame(expected, received.get());
    }

    @Test
    void subscribe_returnsDisposable() {
        Disposable d = Observable.just(1).subscribe(item -> {
        });

        assertNotNull(d);
    }

    @Test
    void subscribe_withOnNextAndOnError_handlesError() {
        AtomicReference<Throwable> received = new AtomicReference<>();
        RuntimeException expected = new RuntimeException("ошибка");

        Observable.error(expected).subscribe(item -> {
        }, received::set);

        assertSame(expected, received.get());
    }

    @Test
    void subscribe_onNextOnly_throwsOnError() {
        assertThrows(RuntimeException.class, () ->
                Observable.error(new RuntimeException("ошибка")).subscribe(item -> {
                })
        );
    }

    @Test
    void dispose_stopsEmission() {
        List<Integer> items = new ArrayList<>();

        Observable.<Integer>create(emitter -> {

            for (int i = 1; i <= 5; i++) {

                if (emitter.isDisposed()) {
                    return;
                }

                emitter.onNext(i);

                if (i == 3) {
                    emitter.dispose();
                }
            }
        }).subscribe(items::add);

        assertEquals(List.of(1, 2, 3), items);
    }

    @Test
    void map_transformsItems() {
        List<String> result = new ArrayList<>();

        Observable.just(1, 2, 3)
                .map(i -> "N" + i)
                .subscribe(result::add);

        assertEquals(List.of("N1", "N2", "N3"), result);
    }

    @Test
    void map_errorInMapper_callsOnError() {
        AtomicReference<Throwable> received = new AtomicReference<>();

        Observable.just(1, 2, 0)
                .map(i -> 10 / i)
                .subscribe(item -> {
                }, received::set);

        assertNotNull(received.get());
        assertInstanceOf(ArithmeticException.class, received.get());
    }

    @Test
    void map_propagatesUpstreamError() {
        RuntimeException expected = new RuntimeException("upstream");
        AtomicReference<Throwable> received = new AtomicReference<>();

        Observable.<Integer>error(expected)
                .map(i -> i * 2)
                .subscribe(item -> {
                }, received::set);

        assertSame(expected, received.get());
    }

    @Test
    void filter_selectsMatchingItems() {
        List<Integer> result = new ArrayList<>();

        Observable.just(1, 2, 3, 4, 5)
                .filter(i -> i % 2 == 0)
                .subscribe(result::add);

        assertEquals(List.of(2, 4), result);
    }

    @Test
    void filter_errorInPredicate_callsOnError() {
        AtomicReference<Throwable> received = new AtomicReference<>();

        Observable.just("1", "abc", "3")
                .filter(s -> Integer.parseInt(s) > 0)
                .subscribe(item -> {
                }, received::set);

        assertNotNull(received.get());
    }

    @Test
    void filter_completesWhenUpstreamCompletes() {
        AtomicBoolean completed = new AtomicBoolean(false);

        Observable.just(1, 2, 3)
                .filter(i -> i > 10)
                .subscribe(item -> {
                }, error -> {
                }, () -> completed.set(true));

        assertTrue(completed.get());
    }

    @Test
    void flatMap_expandsItems() {
        List<String> result = new ArrayList<>();

        Observable.just(1, 2)
                .flatMap(i -> Observable.just(i + "a", i + "b"))
                .subscribe(result::add);

        assertEquals(4, result.size());
        assertTrue(result.containsAll(List.of("1a", "1b", "2a", "2b")));
    }

    @Test
    void flatMap_errorInMapper_callsOnError() {
        AtomicReference<Throwable> received = new AtomicReference<>();

        Observable.just(1, 2)
                .flatMap(i -> {

                    if (i == 2) {
                        throw new RuntimeException("mapper ошибка");
                    }

                    return Observable.just(i);
                })
                .subscribe(item -> {
                }, received::set);

        assertNotNull(received.get());
    }

    @Test
    void flatMap_errorInInnerObservable_callsOnError() {
        AtomicReference<Throwable> received = new AtomicReference<>();

        Observable.just(1, 2)
                .flatMap(i -> {

                    if (i == 2) {
                        return Observable.error(new RuntimeException("inner ошибка"));
                    }

                    return Observable.just(i);
                })
                .subscribe(item -> {
                }, received::set);

        assertNotNull(received.get());
    }

    @Test
    void flatMap_emptyInner_completes() {
        List<Integer> result = new ArrayList<>();
        AtomicBoolean completed = new AtomicBoolean(false);

        Observable.just(1, 2)
                .flatMap(i -> Observable.<Integer>empty())
                .subscribe(result::add, error -> {
                }, () -> completed.set(true));

        assertTrue(result.isEmpty());
        assertTrue(completed.get());
    }

    @Test
    void onErrorResumeNext_switchesToFallback() {
        List<Integer> result = new ArrayList<>();

        Observable.<Integer>create(emitter -> {
                    emitter.onNext(1);
                    emitter.onError(new RuntimeException("ошибка"));
                })
                .onErrorResumeNext(t -> Observable.just(99))
                .subscribe(result::add);

        assertEquals(List.of(1, 99), result);
    }

    @Test
    void onErrorResumeNext_noError_passesThrough() {
        List<Integer> result = new ArrayList<>();

        Observable.just(1, 2, 3)
                .onErrorResumeNext(t -> Observable.just(99))
                .subscribe(result::add);

        assertEquals(List.of(1, 2, 3), result);
    }

    @Test
    void onErrorResumeNext_fallbackError_callsOnError() {
        AtomicReference<Throwable> received = new AtomicReference<>();
        RuntimeException fallbackError = new RuntimeException("fallback ошибка");

        Observable.<Integer>error(new RuntimeException("original"))
                .onErrorResumeNext(t -> Observable.error(fallbackError))
                .subscribe(item -> {
                }, received::set);

        assertSame(fallbackError, received.get());
    }

    @Test
    void chainedOperators_mapAndFilter() {
        List<String> result = new ArrayList<>();

        Observable.just(1, 2, 3, 4, 5)
                .filter(i -> i % 2 != 0)
                .map(i -> "Нечетное: " + i)
                .subscribe(result::add);

        assertEquals(List.of("Нечетное: 1", "Нечетное: 3", "Нечетное: 5"), result);
    }
}
