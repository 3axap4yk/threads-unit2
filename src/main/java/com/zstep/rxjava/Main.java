package com.zstep.rxjava;

import com.zstep.rxjava.schedulers.IOThreadScheduler;
import com.zstep.rxjava.schedulers.ComputationScheduler;

public class Main {
    public static void main(String[] args) throws InterruptedException {
        System.out.println("--- Starting Mini-RxJava Demo ---");

        // 1. пример с Map и Filter
        System.out.println("\n--- Test 1: Map & Filter ---");
        Observable.just(1, 2, 3, 4, 5, 6)
                .filter(x -> x % 2 == 0)
                .map(x -> "Number: " + x)
                .subscribe(new Observer<String>() {
                    public void onNext(String item) { System.out.println("Received: " + item); }
                    public void onError(Throwable t) { t.printStackTrace(); }
                    public void onComplete() { System.out.println("Completed!"); }
                });

        // 2. Пример с Schedulers
        System.out.println("\n--- Test 2: Schedulers ---");
        System.out.println("Main Thread: " + Thread.currentThread().getName());

        Observable.just("Data from IO")
                .subscribeOn(new IOThreadScheduler())
                .observeOn(new ComputationScheduler())
                .map(s -> s.toUpperCase())
                .subscribe(new Observer<String>() {
                    public void onNext(String item) {
                        System.out.println("Received on: " + Thread.currentThread().getName() + " -> " + item);
                    }
                    public void onError(Throwable t) { t.printStackTrace(); }
                    public void onComplete() { System.out.println("Async Completed!"); }
                });

        Thread.sleep(1000);

        System.out.println("--- Demo Finished ---");
    }
}