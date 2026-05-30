package com.zstep.rxjava;

public interface Disposable {
    void dispose();
    boolean isDisposed();

    static Disposable empty() {
        return new Disposable() {
            @Override
            public void dispose() {}
            @Override
            public boolean isDisposed() { return false; }
        };
    }
}