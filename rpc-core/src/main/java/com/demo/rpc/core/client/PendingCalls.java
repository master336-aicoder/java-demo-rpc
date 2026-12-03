package com.demo.rpc.core.client;

import com.demo.rpc.common.protocol.RpcResponse;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/**
 * 未完成请求表：requestId -> CompletableFuture。
 *
 * <p>这是单连接全双工复用的核心：收到响应时按 id 找 Future 并 complete，
 * 调用线程在 Future 上等待，不同请求的响应可以乱序返回。</p>
 *
 * <p>超时清理必须由定时器主动移除，否则长跑进程会内存泄漏。</p>
 */
public class PendingCalls implements AutoCloseable {

    private final ConcurrentHashMap<Long, CompletableFuture<RpcResponse>> pending = new ConcurrentHashMap<>();
    private final ScheduledExecutorService sweeper = Executors.newSingleThreadScheduledExecutor(r -> {
        Thread t = new Thread(r, "rpc-timeout-sweeper");
        t.setDaemon(true);
        return t;
    });

    public CompletableFuture<RpcResponse> register(long requestId, long timeoutMillis) {
        CompletableFuture<RpcResponse> future = new CompletableFuture<>();
        pending.put(requestId, future);
        sweeper.schedule(() -> {
            CompletableFuture<RpcResponse> removed = pending.remove(requestId);
            if (removed != null && !removed.isDone()) {
                removed.completeExceptionally(new java.util.concurrent.TimeoutException(
                        "RPC 调用超时: requestId=" + requestId + ", timeout=" + timeoutMillis + "ms"));
            }
        }, timeoutMillis, TimeUnit.MILLISECONDS);
        return future;
    }

    /** 响应到达时调用。返回 false 表示请求已超时被清理（迟到的响应直接丢弃）。 */
    public boolean complete(long requestId, RpcResponse response) {
        CompletableFuture<RpcResponse> future = pending.remove(requestId);
        if (future == null) {
            return false;
        }
        return future.complete(response);
    }

    public int size() {
        return pending.size();
    }

    @Override
    public void close() {
        pending.forEach((id, future) -> future.completeExceptionally(
                new IllegalStateException("RPC client closed")));
        pending.clear();
        sweeper.shutdownNow();
    }
}
