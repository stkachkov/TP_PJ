package ru.mephi.multithreading.tp;

public interface RejectedExecutionHandler {
    void rejectedExecution(Runnable r, CustomThreadPool e);
}
