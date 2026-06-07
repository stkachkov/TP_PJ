package ru.mephi.multithreading.tp;

import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

public class Main {

    static void main() throws Exception {
        System.out.println("--- Running Test 1: Basic Execution and Shutdown ---");
        testBasicExecutionAndShutdown();
        System.out.println("--- Test 1 Finished ---");

        Thread.sleep(1000);

        System.out.println("--- Running Test 2: Thread Keep-Alive ---");
        testThreadKeepAlive();
        System.out.println("--- Test 2 Finished ---");

        Thread.sleep(1000);

        System.out.println("--- Running Test 3: Rejection Policy ---");
        testRejectionPolicy();
        System.out.println("--- Test 3 Finished ---");

        Thread.sleep(1000);

        System.out.println("--- Running Test 4: Submit and Future Get ---");
        testSubmitAndFutureGet();
        System.out.println("--- Test 4 Finished ---");

        Thread.sleep(1000);
        
        System.out.println("--- Running Test 5: ShutdownNow ---");
        testShutdownNow();
        System.out.println("--- Test 5 Finished ---");

        Thread.sleep(1000);

        System.out.println("--- Running Test 6: Min Spare Threads ---");
        testMinSpareThreads();
        System.out.println("--- Test 6 Finished ---");
        
        System.out.println("All tests finished.");
    }

    private static void testMinSpareThreads() throws InterruptedException {
        System.out.println("Creating pool with corePoolSize=0, maxPoolSize=2, minSpareThreads=1, keepAliveTime=1s, queueSize=1");
        CustomThreadPool pool = new CustomThreadPool(0, 2, 1, 1, TimeUnit.SECONDS, 1, 1);
        System.out.println("Pool created: " + pool);

        System.out.println("Waiting for minSpareThreads to start...");
        Thread.sleep(500);
        System.out.println("Submitting a task to utilize spare thread...");
        AtomicInteger taskCount = new AtomicInteger(0);
        pool.execute(() -> {
            System.out.println("Task running on spare thread: " + Thread.currentThread().getName());
            taskCount.incrementAndGet();
        });

        Thread.sleep(500);
        System.out.println("Pool after submitting task: " + pool);
        if (taskCount.get() == 1) {
            System.out.println("SUCCESS: Task executed by spare thread.");
        } else {
            System.out.println("FAILURE: Task not executed by spare thread.");
        }

        pool.shutdown();
        TimeUnit.SECONDS.sleep(1);
    }

    private static void testBasicExecutionAndShutdown() throws InterruptedException {
        CustomThreadPool pool = new CustomThreadPool(2, 2, 2, 1, TimeUnit.SECONDS, 2, 10);
        System.out.println("Pool created: " + pool);

        AtomicInteger tasksCompleted = new AtomicInteger(0);
        for (int i = 0; i < 4; i++) {
            pool.execute(() -> {
                try {
                    Thread.sleep(500);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
                tasksCompleted.incrementAndGet();
            });
        }

        Thread.sleep(2000); 

        pool.shutdown();
        
        TimeUnit.SECONDS.sleep(2); 

        System.out.println("Tasks completed: " + tasksCompleted.get() + " (Expected: 4)");
        System.out.println("Pool after shutdown: " + pool);
    }

    private static void testThreadKeepAlive() throws InterruptedException {
        CustomThreadPool pool = new CustomThreadPool(1, 2, 1, 1, TimeUnit.SECONDS, 1, 2);
        System.out.println("Pool created: " + pool);

        pool.execute(() -> {
            System.out.println("Task 1 (long) starts on thread: " + Thread.currentThread().getName());
            try { 
                Thread.sleep(1000); 
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            System.out.println("Task 1 finishes.");
        });
        pool.execute(() -> {
            System.out.println("Task 2 starts on thread: " + Thread.currentThread().getName());
            try { 
                Thread.sleep(500); 
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        });
        pool.execute(() -> {
            System.out.println("Task 3 starts on thread: " + Thread.currentThread().getName());
            try { 
                Thread.sleep(500); 
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        });

        Thread.sleep(500);
        System.out.println("Pool during execution: " + pool);
        
        Thread.sleep(2000);
        System.out.println("Pool after tasks finished: " + pool);
        
        System.out.println("Waiting for idle thread to terminate (more than 1 second)...");
        Thread.sleep(1500);
        
        System.out.println("Pool after keep-alive timeout: " + pool);
        pool.shutdown();
        TimeUnit.SECONDS.sleep(1);
    }

    private static void testRejectionPolicy() throws InterruptedException {
        CustomThreadPool pool = new CustomThreadPool(1, 1, 1, 1, TimeUnit.SECONDS, 1, 1);
        System.out.println("Pool created: " + pool);
        
        pool.execute(() -> { 
            try { 
                Thread.sleep(1000); 
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            } 
        });
        pool.execute(() -> { 
            try { 
                Thread.sleep(1000); 
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            } 
        });

        System.out.println("Pool is full. Submitting one more task to test rejection...");
        try {
            pool.execute(() -> System.out.println("This should not run!"));
        } catch (RejectedExecutionException e) {
            System.out.println("SUCCESS: Caught expected exception: " + e.getClass().getSimpleName());
        }
        
        pool.shutdown();
        Thread.sleep(2500);
    }

    private static void testSubmitAndFutureGet() throws ExecutionException, InterruptedException {
        CustomThreadPool pool = new CustomThreadPool(1, 1, 1, 1, TimeUnit.SECONDS, 1, 1);
        System.out.println("Pool created: " + pool);

        System.out.println("Submitting a callable...");
        Future<String> future = pool.submit(() -> {
            System.out.println("Callable is running...");
            try {
                TimeUnit.SECONDS.sleep(1);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            return "Hello from Callable!";
        });

        System.out.println("Waiting for future.get()...");
        String result = future.get();
        System.out.println("SUCCESS: Future result received: '" + result + "'");

        pool.shutdown();
        TimeUnit.SECONDS.sleep(2);
    }
    
    private static void testShutdownNow() throws InterruptedException {
        CustomThreadPool pool = new CustomThreadPool(1, 1, 1, 1, TimeUnit.SECONDS, 1, 5);
        System.out.println("Pool created: " + pool);

        pool.execute(() -> {
            System.out.println("Long running task started...");
            try {
                Thread.sleep(10000);
            } catch (InterruptedException e) {
                System.out.println("Long running task interrupted.");
                Thread.currentThread().interrupt();
            }
        });
        
        for(int i = 0; i < 5; i++) {
            pool.execute(() -> System.out.println("This task should not run."));
        }

        Thread.sleep(100); 
        System.out.println("Pool state before shutdownNow: " + pool);
        pool.shutdownNow();
        System.out.println("shutdownNow() called.");
        Thread.sleep(100);
        System.out.println("Pool state after shutdownNow: " + pool);
    }
}
