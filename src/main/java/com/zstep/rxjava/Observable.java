package com.zstep.rxjava;

import java.util.function.Function;
import java.util.function.Predicate;

public class Observable<T> {

    private final SubscribeFunction<T> source;

    @FunctionalInterface
    public interface SubscribeFunction<T> {
        void subscribe(Observer<T> observer);
    }

    public Observable(SubscribeFunction<T> source) {
        this.source = source;
    }

    // 1. Создание Observable
    public static <T> Observable<T> create(SubscribeFunction<T> source) {
        return new Observable<>(source);
    }

    public static <T> Observable<T> just(T... items) {
        return create(observer -> {
            for (T item : items) {
                if (observer instanceof SafeObserver && ((SafeObserver<?>) observer).isDisposed()) return;
                observer.onNext(item);
            }
            observer.onComplete();
        });
    }

    // 2. Подописка
    public Disposable subscribe(Observer<T> observer) {
        // Оборачиваем в SafeObserver для обработки ошибок
        SafeObserver<T> safeObserver = new SafeObserver<>(observer);
        source.subscribe(safeObserver);
        return safeObserver;
    }

    // 3. Оператор Map
    public <R> Observable<R> map(Function<T, R> mapper) {
        return create(observer -> {
            this.subscribe(new Observer<T>() {
                @Override
                public void onNext(T item) {
                    try {
                        observer.onNext(mapper.apply(item));
                    } catch (Exception e) {
                        observer.onError(e);
                    }
                }
                @Override
                public void onError(Throwable t) { observer.onError(t); }
                @Override
                public void onComplete() { observer.onComplete(); }
            });
        });
    }

    // 4. Оператор Filter
    public Observable<T> filter(Predicate<T> predicate) {
        return create(observer -> {
            this.subscribe(new Observer<T>() {
                @Override
                public void onNext(T item) {
                    try {
                        if (predicate.test(item)) {
                            observer.onNext(item);
                        }
                    } catch (Exception e) {
                        observer.onError(e);
                    }
                }
                @Override
                public void onError(Throwable t) { observer.onError(t); }
                @Override
                public void onComplete() { observer.onComplete(); }
            });
        });
    }

    // 5. Оператор FlatMap
    public <R> Observable<R> flatMap(Function<T, Observable<R>> mapper) {
        return create(observer -> {
            this.subscribe(new Observer<T>() {
                @Override
                public void onNext(T item) {
                    try {
                        Observable<R> mappedObservable = mapper.apply(item);
                        mappedObservable.subscribe(new Observer<R>() {
                            @Override
                            public void onNext(R r) { observer.onNext(r); }
                            @Override
                            public void onError(Throwable t) { observer.onError(t); }
                            @Override
                            public void onComplete() { /* Ждем завершения основного потока */ }
                        });
                    } catch (Exception e) {
                        observer.onError(e);
                    }
                }
                @Override
                public void onError(Throwable t) { observer.onError(t); }
                @Override
                public void onComplete() { observer.onComplete(); }
            });
        });
    }

    // 6. subscribeOn
    public Observable<T> subscribeOn(Scheduler scheduler) {
        return create(observer -> {
            scheduler.execute(() -> {
                this.subscribe(observer);
            });
        });
    }

    // 7. observeOn
    public Observable<T> observeOn(Scheduler scheduler) {
        return create(observer -> {
            this.subscribe(new Observer<T>() {
                @Override
                public void onNext(T item) {
                    scheduler.execute(() -> observer.onNext(item));
                }
                @Override
                public void onError(Throwable t) {
                    scheduler.execute(() -> observer.onError(t));
                }
                @Override
                public void onComplete() {
                    scheduler.execute(observer::onComplete);
                }
            });
        });
    }

    private static class SafeObserver<T> implements Observer<T>, Disposable {
        private final Observer<T> delegate;
        private volatile boolean disposed = false;

        public SafeObserver(Observer<T> delegate) {
            this.delegate = delegate;
        }

        @Override
        public void onNext(T item) {
            if (!disposed) {
                try {
                    delegate.onNext(item);
                } catch (Exception e) {
                    disposed = true;
                    delegate.onError(e);
                }
            }
        }

        @Override
        public void onError(Throwable t) {
            if (!disposed) {
                disposed = true;
                delegate.onError(t);
            }
        }

        @Override
        public void onComplete() {
            if (!disposed) {
                disposed = true;
                delegate.onComplete();
            }
        }

        @Override
        public void dispose() {
            disposed = true;
        }

        @Override
        public boolean isDisposed() {
            return disposed;
        }
    }
}