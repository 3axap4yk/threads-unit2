package com.zstep.rxjava.schedulers;

import com.zstep.rxjava.Scheduler;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

public class ComputationScheduler implements Scheduler {
    private static final ExecutorService executor = Executors.newFixedThreadPool(
            Runtime.getRuntime().availableProcessors(), r -> {
                Thread t = new Thread(r, "Rx-Computation-" + System.nanoTime());
                t.setDaemon(true);
                return t;
            });

    @Override
    public void execute(Runnable task) {
        executor.execute(task);
    }
}