package com.rxjava.core;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class DisposableTest {

    @Test
    void disposableImpl_initiallyNotDisposed() {
        DisposableImpl d = new DisposableImpl();

        assertFalse(d.isDisposed());
    }

    @Test
    void disposableImpl_disposeChangesState() {
        DisposableImpl d = new DisposableImpl();
        d.dispose();

        assertTrue(d.isDisposed());
    }

    @Test
    void disposableImpl_doubleDisposeIsSafe() {
        DisposableImpl d = new DisposableImpl();
        d.dispose();
        d.dispose();

        assertTrue(d.isDisposed());
    }

    @Test
    void compositeDisposable_disposesAll() {
        CompositeDisposable composite = new CompositeDisposable();
        DisposableImpl d1 = new DisposableImpl();
        DisposableImpl d2 = new DisposableImpl();
        DisposableImpl d3 = new DisposableImpl();

        composite.add(d1);
        composite.add(d2);
        composite.add(d3);
        composite.dispose();

        assertTrue(d1.isDisposed());
        assertTrue(d2.isDisposed());
        assertTrue(d3.isDisposed());
        assertTrue(composite.isDisposed());
    }

    @Test
    void compositeDisposable_addAfterDispose_immediatelyDisposesNew() {
        CompositeDisposable composite = new CompositeDisposable();
        composite.dispose();

        DisposableImpl d = new DisposableImpl();
        composite.add(d);

        assertTrue(d.isDisposed());
    }

    @Test
    void compositeDisposable_size() {
        CompositeDisposable composite = new CompositeDisposable();

        assertEquals(0, composite.size());

        composite.add(new DisposableImpl());
        composite.add(new DisposableImpl());

        assertEquals(2, composite.size());
    }

    @Test
    void compositeDisposable_doubleDisposeIsSafe() {
        CompositeDisposable composite = new CompositeDisposable();
        DisposableImpl d = new DisposableImpl();
        composite.add(d);

        composite.dispose();
        composite.dispose();

        assertTrue(d.isDisposed());
    }
}
