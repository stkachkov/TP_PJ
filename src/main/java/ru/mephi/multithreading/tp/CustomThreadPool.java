package ru.mephi.multithreading.tp;

import java.util.concurrent.Callable;
import java.util.concurrent.Future;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ThreadFactory;
import java.util.HashSet;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.ReentrantLock;
import java.util.List;

public class CustomThreadPool implements CustomExecutor {

    private final int corePoolSize;
    private final int maxPoolSize;
    private final long keepAliveTime;
    private final List<BlockingQueue<Runnable>> workQueues;
    private final AtomicInteger nextQueueIndex = new AtomicInteger(0);
    private final ThreadFactory threadFactory;
    private final RejectedExecutionHandler handler;
    private final Set<Worker> workers = new HashSet<>();
    private volatile boolean isShutdown = false;
    private final ReentrantLock mainLock = new ReentrantLock();
    private final int minSpareThreads;

    public CustomThreadPool(int corePoolSize, int maxPoolSize, int minSpareThreads, long keepAliveTime, TimeUnit unit, int numQueues, int queueSize) {
        this(corePoolSize, maxPoolSize, minSpareThreads, keepAliveTime, unit, numQueues, queueSize, new CustomThreadFactory(), new AbortPolicy());
    }

    public CustomThreadPool(int corePoolSize, int maxPoolSize, int minSpareThreads, long keepAliveTime, TimeUnit unit,
                            int numQueues, int queueCapacityPerQueue, ThreadFactory threadFactory, RejectedExecutionHandler handler) {
        if (corePoolSize < 0 || maxPoolSize <= 0 || maxPoolSize < corePoolSize || keepAliveTime < 0 || minSpareThreads < 0 || minSpareThreads > maxPoolSize || numQueues <= 0) {
            throw new IllegalArgumentException();
        }
        this.corePoolSize = corePoolSize;
        this.maxPoolSize = maxPoolSize;
        this.minSpareThreads = minSpareThreads;
        this.keepAliveTime = unit.toNanos(keepAliveTime);
        this.threadFactory = threadFactory;
        this.handler = handler;

        this.workQueues = new java.util.ArrayList<>(numQueues);
        for (int i = 0; i < numQueues; i++) {
            this.workQueues.add(new LinkedBlockingQueue<>(queueCapacityPerQueue));
        }
    }

    @Override
    public void execute(Runnable command) {
        mainLock.lock();
        try {
            if (isShutdown) {
                handler.rejectedExecution(command, this);
                System.out.println("[Rejected] Task " + command.toString() + " was rejected due to shutdown!");
                return;
            }


            while (workers.size() < minSpareThreads && workers.size() < maxPoolSize) {
                addWorker();
            }

            boolean offered = false;
            int startQueueIndex = nextQueueIndex.get();
            for (int i = 0; i < workQueues.size(); i++) {
                int queueIdx = (startQueueIndex + i) % workQueues.size();
                BlockingQueue<Runnable> queue = workQueues.get(queueIdx);
                if (queue.offer(command)) {
                    nextQueueIndex.set((queueIdx + 1) % workQueues.size());
                    offered = true;
                    
                    System.out.println("[Pool] Task accepted into queue #" + queueIdx + ": " + command.toString());
                    break;
                }
            }

            if (offered) {
                if (workers.size() < corePoolSize) {
                    addWorker();
                }
                return;
            }

            if (workers.size() < maxPoolSize) {
                if (addWorker()) {
                    for (int i = 0; i < workQueues.size(); i++) {
                        int queueIdx = (nextQueueIndex.get() + i) % workQueues.size();
                        BlockingQueue<Runnable> queue = workQueues.get(queueIdx);
                        if (queue.offer(command)) {
                            nextQueueIndex.set((queueIdx + 1) % workQueues.size());
                            System.out.println("[Pool] Task accepted into queue #" + queueIdx + " after worker creation: " + command.toString());
                            return;
                        }
                    }
                }
            }

            handler.rejectedExecution(command, this);
            System.out.println("[Rejected] Task " + command.toString() + " was rejected due to overload!");

        } finally {
            mainLock.unlock();
        }
    }

    @Override
    public <T> Future<T> submit(Callable<T> task) {
        if (task == null) {
            throw new NullPointerException();
        }
        FutureTask<T> futureTask = new FutureTask<>(task);
        execute(futureTask);
        return futureTask;
    }

    @Override
    public String toString() {
         mainLock.lock();
        try {
            int totalQueueSize = 0;
            for (BlockingQueue<Runnable> queue : workQueues) {
                totalQueueSize += queue.size();
            }
            return "CustomThreadPool{" +
                    "corePoolSize=" + corePoolSize +
                    ", maxPoolSize=" + maxPoolSize +
                    ", minSpareThreads=" + minSpareThreads +
                    ", workers=" + workers.size() +
                    ", queueSize=" + totalQueueSize +
                    ", isShutdown=" + isShutdown +
                    '}';
        } finally {
            mainLock.unlock();
        }
    }

    @Override
    public void shutdown() {
        mainLock.lock();
        try {
            isShutdown = true;
            for (Worker worker : workers) {
                worker.interruptIfIdle();
            }
        } finally {
            mainLock.unlock();
        }
    }

    @Override
    public void shutdownNow() {
        mainLock.lock();
        try {
            isShutdown = true;
            for (Worker worker : workers) {
                worker.interruptNow();
            }
            for (BlockingQueue<Runnable> queue : workQueues) {
                queue.clear();
            }
        } finally {
            mainLock.unlock();
        }
    }

    private boolean addWorker() {
        if (isShutdown) {
            return false;
        }
        if (workers.size() >= maxPoolSize) {
            return false;
        }

        int queueIndex = workers.size() % workQueues.size(); 
        BlockingQueue<Runnable> assignedQueue = workQueues.get(queueIndex);

        Worker worker = new Worker(assignedQueue); 
        workers.add(worker);
        Thread thread = threadFactory.newThread(worker);
        worker.thread = thread;
        thread.start();
        return true;
    }

    private void processWorkerExit(Worker worker) {
        mainLock.lock();
        try {
            workers.remove(worker);
        } finally {
            mainLock.unlock();
        }
    }

    private class Worker implements Runnable {
        Thread thread;
        private final BlockingQueue<Runnable> workerQueue;

        Worker(BlockingQueue<Runnable> workerQueue) {
            this.workerQueue = workerQueue;
        }

        @Override
        public void run() {
            runWorker(this);
        }

        void interruptIfIdle() {
            if(thread != null && !thread.isInterrupted()) {
               thread.interrupt();
            }
        }
        void interruptNow() {
            if(thread != null && !thread.isInterrupted()) {
                thread.interrupt();
            }
        }
    }

    private void runWorker(Worker worker) {
        Thread thread = Thread.currentThread();
        Runnable task = null; 

        try {
            while (task != null || (task = getTask(worker.workerQueue)) != null) { 
                 System.out.println("[" + thread.getName() + "] executes task");
                task.run();
                task = null;
            }
        } catch (InterruptedException _) {
        } finally {
            processWorkerExit(worker);
            System.out.println("[" + thread.getName() + "] terminated.");
        }
    }

    private Runnable getTask(BlockingQueue<Runnable> queue) throws InterruptedException {
        for (;;) {
            if (isShutdown && queue.isEmpty()) { 
                return null;
            }

            boolean allowTimedWait = workers.size() > corePoolSize;
            
            Runnable r = (allowTimedWait && keepAliveTime > 0)
                ? queue.poll(keepAliveTime, TimeUnit.NANOSECONDS) 
                : queue.take(); 

            if (r != null) {
                return r;
            }

            if (allowTimedWait) {
                System.out.println("[Worker] " + Thread.currentThread().getName() + " idle timeout, stopping.");
                return null;
            }
        }
    }

    private static class CustomThreadFactory implements ThreadFactory {
        private final AtomicInteger threadNumber = new AtomicInteger(1);
        
        @Override
        public Thread newThread(Runnable r) {
            final String namePrefix = "MyPool-worker-";
            Thread t = new Thread(r, namePrefix + threadNumber.getAndIncrement());
            System.out.println("[ThreadFactory] Creating new thread: " + t.getName());
            return t;
        }
    }
}
