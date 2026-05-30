package com.zstep.rxjava;

public interface Scheduler {
    void execute(Runnable task);
}