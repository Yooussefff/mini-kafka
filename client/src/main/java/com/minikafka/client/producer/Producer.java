package com.minikafka.client.producer;

import com.minikafka.client.BrokerException;
import com.minikafka.client.network.NetworkClient;
import com.minikafka.common.protocol.ApiKey;
import com.minikafka.common.protocol.ErrorCode;
import com.minikafka.common.protocol.ResponseFrame;
import com.minikafka.common.protocol.api.ProduceRecord;
import com.minikafka.common.protocol.api.ProduceRequest;
import com.minikafka.common.protocol.api.ProduceResponse;
import com.minikafka.common.protocol.api.ProduceResult;

import java.io.IOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

public class Producer implements AutoCloseable {

    private static final long CLOSE_TIMEOUT_SECONDS = 10;

    private final NetworkClient networkClient;
    private final int batchSize;
    private final long lingerMs;
    private final int retries;
    private final long retryBackoffMs;
    private final ScheduledExecutorService scheduler = Executors.newSingleThreadScheduledExecutor(Thread.ofVirtual().factory());
    private final Map<String, Batch> batches = new HashMap<>();
    private final Object lock = new Object();
    private final Set<CompletableFuture<Void>> inFlight = ConcurrentHashMap.newKeySet();

    public Producer(String host, int port) throws IOException {
        this(ProducerConfig.defaults(host, port));
    }

    public Producer(ProducerConfig config) throws IOException {
        this.networkClient = new NetworkClient(config.host(), config.port(), config.requestTimeoutMs());
        this.batchSize = config.batchSize();
        this.lingerMs = config.lingerMs();
        this.retries = config.retries();
        this.retryBackoffMs = config.retryBackoffMs();
    }

    public CompletableFuture<RecordMetadata> send(String topic, byte[] key, byte[] value) {
        return send(topic, null, key, value);
    }

    public CompletableFuture<RecordMetadata> send(String topic, Integer partition, byte[] key, byte[] value) {
        ProduceRecord record = new ProduceRecord(partition == null ? -1 : partition, key, value);
        CompletableFuture<RecordMetadata> future = new CompletableFuture<>();
        Batch ready = null;

        synchronized (lock) {
            Batch batch = batches.computeIfAbsent(topic, t -> new Batch(new ArrayList<>(), new ArrayList<>()));
            batch.records().add(record);
            batch.futures().add(future);
            if (batch.records().size() >= batchSize || lingerMs == 0) {
                batches.remove(topic);
                ready = batch;
            } else if (batch.records().size() == 1) {
                scheduler.schedule(() -> sendIfStillOpen(topic, batch), lingerMs, TimeUnit.MILLISECONDS);
            }
        }

        if (ready != null) {
            sendBatch(topic, ready);
        }
        return future;
    }

    public void flush() {
        Map<String, Batch> open;
        synchronized (lock) {
            open = new HashMap<>(batches);
            batches.clear();
        }
        open.forEach(this::sendBatch);
    }

    @Override
    public void close() {
        flush();
        try {
            CompletableFuture.allOf(inFlight.toArray(new CompletableFuture[0])).get(CLOSE_TIMEOUT_SECONDS, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } catch (ExecutionException | TimeoutException ignored) {
        }
        scheduler.shutdownNow();
        networkClient.close();
    }

    private void sendIfStillOpen(String topic, Batch batch) {
        synchronized (lock) {
            if (batches.get(topic) != batch) {
                return;
            }
            batches.remove(topic);
        }
        sendBatch(topic, batch);
    }

    private void sendBatch(String topic, Batch batch) {
        CompletableFuture<Void> done = CompletableFuture.allOf(batch.futures().toArray(new CompletableFuture[0]));
        inFlight.add(done);
        done.whenComplete((ignored, error) -> inFlight.remove(done));

        byte[] payload = new ProduceRequest(topic, batch.records()).toBytes();
        trySend(topic, batch, payload, 0);
    }

    private void trySend(String topic, Batch batch, byte[] payload, int attempt) {
        networkClient.send(ApiKey.PRODUCE, payload)
                .whenComplete((response, error) -> complete(topic, batch, payload, attempt, response, error));
    }

    private void complete(String topic, Batch batch, byte[] payload, int attempt, ResponseFrame response, Throwable error) {
        if (error != null) {
            if (NetworkClient.isRetriable(error) && attempt < retries) {
                retryLater(topic, batch, payload, attempt + 1);
            } else {
                failAll(batch, error);
            }
            return;
        }
        if (response.errorCode() != ErrorCode.NONE) {
            failAll(batch, new BrokerException(response.errorCode()));
            return;
        }
        try {
            List<ProduceResult> results = ProduceResponse.fromBytes(response.payload()).results();
            for (int i = 0; i < batch.futures().size(); i++) {
                ProduceResult result = results.get(i);
                batch.futures().get(i).complete(new RecordMetadata(topic, result.partition(), result.offset()));
            }
        } catch (RuntimeException e) {
            failAll(batch, e);
        }
    }

    private void retryLater(String topic, Batch batch, byte[] payload, int attempt) {
        try {
            scheduler.schedule(() -> trySend(topic, batch, payload, attempt), retryBackoffMs, TimeUnit.MILLISECONDS);
        } catch (RejectedExecutionException e) {
            failAll(batch, e);
        }
    }

    private static void failAll(Batch batch, Throwable error) {
        for (CompletableFuture<RecordMetadata> future : batch.futures()) {
            future.completeExceptionally(error);
        }
    }

    private record Batch(List<ProduceRecord> records, List<CompletableFuture<RecordMetadata>> futures) {}
}
