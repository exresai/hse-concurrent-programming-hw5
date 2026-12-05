package edu.hse.concurrency.links;

import java.io.IOException;
import java.net.URI;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Semaphore;
import java.util.concurrent.StructuredTaskScope;
import java.util.concurrent.ThreadFactory;

public class LinkCheckerImpl implements LinkChecker {

    private final PageFetcher fetcher;
    private final ThreadFactory threadFactory;

    public LinkCheckerImpl(PageFetcher fetcher) {
        this(fetcher, Thread.ofVirtual().factory());
    }

    public LinkCheckerImpl(PageFetcher fetcher, ThreadFactory threadFactory) {
        this.fetcher = Objects.requireNonNull(fetcher, "fetcher");
        this.threadFactory = Objects.requireNonNull(threadFactory, "threadFactory");
    }

    @Override
    public CheckReport check(CheckRequest request) throws InterruptedException {
        Objects.requireNonNull(request, "request");
        long startedAt = System.nanoTime();

        if (Thread.currentThread().isInterrupted()) {
            throw new InterruptedException();
        }

        if (request.startUris().isEmpty()) {
            return new CheckReport(false, Map.of());
        }

        return ScopedValue.where(CheckContext.CHECK_ID, request.checkId())
                .call(() -> runCheck(request, startedAt));
    }

    private CheckReport runCheck(CheckRequest request, long startedAt) throws InterruptedException {
        long timeoutNanos = request.timeout().toNanos();
        Map<URI, LinkResult> results = new ConcurrentHashMap<>();
        Map<String, Semaphore> hostPermits = new ConcurrentHashMap<>();
        Semaphore globalPermits = new Semaphore(request.maxConcurrentRequests(), true);
        Set<URI> visited = new HashSet<>(request.startUris());
        List<URI> level = new ArrayList<>(request.startUris());
        int depth = 0;
        boolean timedOut = false;

        while (!level.isEmpty()) {
            if (Thread.currentThread().isInterrupted()) {
                throw new InterruptedException();
            }

            long remaining = timeoutNanos - (System.nanoTime() - startedAt);
            if (remaining <= 0) {
                timedOut = true;
                break;
            }

            Set<URI> discovered = ConcurrentHashMap.newKeySet();
            int currentDepth = depth;

            try (var scope = StructuredTaskScope.open(
                    StructuredTaskScope.Joiner.<Void>awaitAll(),
                    configuration -> configuration
                            .withThreadFactory(threadFactory)
                            .withTimeout(Duration.ofNanos(remaining)))) {

                for (URI uri : level) {
                    if (scope.isCancelled()) {
                        break;
                    }

                    scope.fork(() -> fetchPage(
                            uri, currentDepth, request, startedAt,
                            timeoutNanos, globalPermits, hostPermits,
                            results, discovered));
                }

                scope.join();
            } catch (StructuredTaskScope.TimeoutException expired) {
                timedOut = true;
            }

            if (Thread.currentThread().isInterrupted()) {
                throw new InterruptedException();
            }

            if (timedOut || level.stream().anyMatch(uri -> !results.containsKey(uri))) {
                timedOut = true;
                break;
            }

            if (depth == request.maxDepth()) {
                break;
            }

            discovered.removeAll(visited);
            visited.addAll(discovered);
            level = new ArrayList<>(discovered);
            depth++;
        }

        if (Thread.currentThread().isInterrupted()) {
            throw new InterruptedException();
        }

        return new CheckReport(timedOut, results);
    }

    private void fetchPage(
            URI uri,
            int depth,
            CheckRequest request,
            long startedAt,
            long timeoutNanos,
            Semaphore globalPermits,
            Map<String, Semaphore> hostPermits,
            Map<URI, LinkResult> results,
            Set<URI> discovered) {

        Semaphore host = hostPermits.computeIfAbsent(
                uri.getHost(),
                ignored -> new Semaphore(request.maxRequestsPerHost(), true));

        boolean hostAcquired = false;
        boolean globalAcquired = false;
        Page page = null;
        boolean ioError = false;
        long completedAt = 0L;

        try {
            host.acquire();
            hostAcquired = true;

            globalPermits.acquire();
            globalAcquired = true;

            if (Thread.currentThread().isInterrupted()
                    || System.nanoTime() - startedAt >= timeoutNanos) {
                return;
            }

            try {
                page = fetcher.fetch(uri);
            } catch (IOException failure) {
                ioError = true;
            }

            completedAt = System.nanoTime();
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            return;
        } finally {
            if (globalAcquired) {
                globalPermits.release();
            }

            if (hostAcquired) {
                host.release();
            }
        }

        if (completedAt - startedAt >= timeoutNanos) {
            return;
        }

        if (ioError) {
            results.put(uri, new LinkResult(
                    depth,
                    LinkResult.Status.IO_ERROR,
                    null
            ));
            return;
        }

        int status = page.statusCode();
        boolean success = status >= 200 && status < 300;

        results.put(uri, new LinkResult(
                depth,
                success
                        ? LinkResult.Status.OK
                        : LinkResult.Status.HTTP_ERROR,
                status
        ));

        if (success && depth < request.maxDepth()) {
            for (URI link : page.links()) {
                PageUris.follow(uri, link).ifPresent(discovered::add);
            }
        }
    }
}
