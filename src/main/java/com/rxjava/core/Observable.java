package com.rxjava.core;

import com.rxjava.schedulers.Scheduler;

import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Predicate;

/**
 * Основной класс реактивного потока.
 * Поддерживает создание, преобразование, управление потоками и подписку.
 */
public class Observable<T> {

    private final ObservableOnSubscribe<T> source;

    protected Observable(ObservableOnSubscribe<T> source) {
        this.source = source;
    }

    public static <T> Observable<T> create(ObservableOnSubscribe<T> source) {
        return new Observable<>(source);
    }

    @SafeVarargs
    public static <T> Observable<T> just(T... items) {
        return new Observable<>(emitter -> {

            for (T item : items) {
                if (emitter.isDisposed()) {
                    return;
                }
                emitter.onNext(item);
            }

            emitter.onComplete();
        });
    }

    public static <T> Observable<T> fromIterable(Iterable<T> iterable) {
        return new Observable<>(emitter -> {

            for (T item : iterable) {
                if (emitter.isDisposed()) {
                    return;
                }
                emitter.onNext(item);
            }

            emitter.onComplete();
        });
    }

    public static <T> Observable<T> empty() {
        return new Observable<>(Emitter::onComplete);
    }

    public static <T> Observable<T> error(Throwable throwable) {
        return new Observable<>(emitter -> emitter.onError(throwable));
    }

    public Disposable subscribe(Observer<T> observer) {
        DisposableImpl disposable = new DisposableImpl();
        EmitterImpl<T> emitter = new EmitterImpl<>(observer, disposable);

        try {
            source.subscribe(emitter);
        } catch (Throwable t) {

            if (disposable.isDisposed()) {

                if (t instanceof RuntimeException re) {
                    throw re;
                }

                throw new RuntimeException(t);
            }

            emitter.onError(t);
        }

        return disposable;
    }

    public Disposable subscribe(Consumer<T> onNext) {
        return subscribe(onNext, throwable -> {
            throw new RuntimeException("onError не задан", throwable);
        }, () -> {
        });
    }

    public Disposable subscribe(Consumer<T> onNext, Consumer<Throwable> onError) {
        return subscribe(onNext, onError, () -> {
        });
    }

    public Disposable subscribe(Consumer<T> onNext, Consumer<Throwable> onError, Runnable onComplete) {
        return subscribe(new Observer<>() {
            @Override
            public void onNext(T item) {
                onNext.accept(item);
            }

            @Override
            public void onError(Throwable t) {
                onError.accept(t);
            }

            @Override
            public void onComplete() {
                onComplete.run();
            }
        });
    }

    public <R> Observable<R> map(Function<T, R> mapper) {
        Observable<T> upstream = this;
        return new Observable<>(emitter -> upstream.subscribe(new Observer<>() {
            @Override
            public void onNext(T item) {
                try {
                    emitter.onNext(mapper.apply(item));
                } catch (Throwable t) {
                    emitter.onError(t);
                }
            }

            @Override
            public void onError(Throwable t) {
                emitter.onError(t);
            }

            @Override
            public void onComplete() {
                emitter.onComplete();
            }
        }));
    }

    public Observable<T> filter(Predicate<T> predicate) {
        Observable<T> upstream = this;
        return new Observable<>(emitter -> upstream.subscribe(new Observer<>() {
            @Override
            public void onNext(T item) {
                try {
                    if (predicate.test(item)) {
                        emitter.onNext(item);
                    }
                } catch (Throwable t) {
                    emitter.onError(t);
                }
            }

            @Override
            public void onError(Throwable t) {
                emitter.onError(t);
            }

            @Override
            public void onComplete() {
                emitter.onComplete();
            }
        }));
    }

    public <R> Observable<R> flatMap(Function<T, Observable<R>> mapper) {
        Observable<T> upstream = this;
        return new Observable<>(emitter -> {
            AtomicInteger activeCount = new AtomicInteger(1);
            AtomicBoolean error = new AtomicBoolean(false);

            upstream.subscribe(new Observer<>() {
                @Override
                public void onNext(T item) {

                    if (error.get()) {
                        return;
                    }

                    activeCount.incrementAndGet();

                    try {
                        Observable<R> inner = mapper.apply(item);
                        inner.subscribe(new Observer<>() {
                            @Override
                            public void onNext(R r) {

                                if (!error.get()) {
                                    emitter.onNext(r);
                                }
                            }

                            @Override
                            public void onError(Throwable t) {

                                if (error.compareAndSet(false, true)) {
                                    emitter.onError(t);
                                }
                            }

                            @Override
                            public void onComplete() {

                                if (activeCount.decrementAndGet() == 0) {
                                    emitter.onComplete();
                                }
                            }
                        });
                    } catch (Throwable t) {

                        if (error.compareAndSet(false, true)) {
                            emitter.onError(t);
                        }
                    }
                }

                @Override
                public void onError(Throwable t) {

                    if (error.compareAndSet(false, true)) {
                        emitter.onError(t);
                    }
                }

                @Override
                public void onComplete() {

                    if (activeCount.decrementAndGet() == 0) {
                        emitter.onComplete();
                    }
                }
            });
        });
    }

    public Observable<T> onErrorResumeNext(Function<Throwable, Observable<T>> fallback) {
        Observable<T> upstream = this;
        return new Observable<>(emitter -> upstream.subscribe(new Observer<>() {
            @Override
            public void onNext(T item) {
                emitter.onNext(item);
            }

            @Override
            public void onError(Throwable t) {
                try {
                    fallback.apply(t).subscribe(new Observer<>() {
                        @Override
                        public void onNext(T item) {
                            emitter.onNext(item);
                        }

                        @Override
                        public void onError(Throwable t2) {
                            emitter.onError(t2);
                        }

                        @Override
                        public void onComplete() {
                            emitter.onComplete();
                        }
                    });
                } catch (Throwable t2) {
                    emitter.onError(t2);
                }
            }

            @Override
            public void onComplete() {
                emitter.onComplete();
            }
        }));
    }

    public Observable<T> subscribeOn(Scheduler scheduler) {
        Observable<T> upstream = this;
        return new Observable<>(emitter -> scheduler.execute(() -> upstream.subscribe(new Observer<>() {
            @Override
            public void onNext(T item) {
                emitter.onNext(item);
            }

            @Override
            public void onError(Throwable t) {
                emitter.onError(t);
            }

            @Override
            public void onComplete() {
                emitter.onComplete();
            }
        })));
    }

    public Observable<T> observeOn(Scheduler scheduler) {
        Observable<T> upstream = this;
        return new Observable<>(emitter -> {
            ConcurrentLinkedQueue<Runnable> queue = new ConcurrentLinkedQueue<>();
            AtomicInteger wip = new AtomicInteger(0);

            Runnable drain = () -> {
                do {
                    Runnable action = queue.poll();

                    if (action != null) {
                        try {
                            action.run();
                        } catch (Throwable t) {
                            queue.clear();
                            emitter.onError(t);
                            return;
                        }
                    }

                } while (wip.decrementAndGet() > 0);
            };

            upstream.subscribe(new Observer<>() {
                @Override
                public void onNext(T item) {
                    queue.offer(() -> emitter.onNext(item));

                    if (wip.getAndIncrement() == 0) {
                        scheduler.execute(drain);
                    }
                }

                @Override
                public void onError(Throwable t) {
                    queue.offer(() -> emitter.onError(t));

                    if (wip.getAndIncrement() == 0) {
                        scheduler.execute(drain);
                    }
                }

                @Override
                public void onComplete() {
                    queue.offer(emitter::onComplete);

                    if (wip.getAndIncrement() == 0) {
                        scheduler.execute(drain);
                    }
                }
            });
        });
    }
}
