package ua.kpi.comsys.vthreads;

import java.lang.management.ManagementFactory;
import java.lang.management.ThreadMXBean;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

public class PerformanceBenchmarkMain {

    private static final int WARMUP_REQUESTS = 1_000;
    private static final int BENCHMARK_REQUESTS = 10_000;
    private static final int THREAD_POOL_SIZE = 200;

    public static void main(String[] args) {
        SearchQuery sampleQuery = new SearchQuery("KBP", "LHR", LocalDate.now().plusMonths(1));
        TravelProviderClient providerClient = new TravelProviderClient(200, 800, 0.15);

        System.out.println("=== ЗАПУСК НАВАНТАЖУВАЛЬНОГО БЕНЧМАРКІНГУ (Java " + Runtime.version() + ") ===");
        System.out.printf("Warm-up запитів: %,d | Benchmark запитів: %,d%n%n", WARMUP_REQUESTS, BENCHMARK_REQUESTS);

        List<BenchmarkMetrics> results = new ArrayList<>();

        try (ThreadPoolFlightHotelAggregator threadPoolAggregator =
                     new ThreadPoolFlightHotelAggregator(THREAD_POOL_SIZE, providerClient)) {
            results.add(runBenchmark("1. ThreadPoolExecutor (" + THREAD_POOL_SIZE + " threads)", threadPoolAggregator, sampleQuery));
        }

        ExecutorService cfPool = Executors.newFixedThreadPool(THREAD_POOL_SIZE);
        try {
            CompletableFutureFlightHotelAggregator cfAggregator =
                    new CompletableFutureFlightHotelAggregator(cfPool, providerClient);
            results.add(runBenchmark("2. CompletableFuture (" + THREAD_POOL_SIZE + " threads)", cfAggregator, sampleQuery));
        } finally {
            cfPool.shutdown();
        }

        VirtualThreadsFlightHotelAggregator vThreadsAggregator =
                new VirtualThreadsFlightHotelAggregator(providerClient);
        results.add(runBenchmark("3. Virtual Threads (PerTask)", vThreadsAggregator, sampleQuery));

        printComparisonTable(results);
    }

    private static BenchmarkMetrics runBenchmark(
            String approachName,
            FlightHotelAggregator aggregator,
            SearchQuery query
    ) {
        System.out.println(">>> Тестування: " + approachName + " ...");

        // 1. Фаза розігріву (Warm-up Phase)
        executeConcurrentBatch(aggregator, query, WARMUP_REQUESTS);

        System.gc();
        ThreadMXBean threadBean = ManagementFactory.getThreadMXBean();
        threadBean.resetPeakThreadCount();

        // 2. Фаза вимірювання (Execution Phase)
        long startNanos = System.nanoTime();
        long[] latenciesMs = executeConcurrentBatch(aggregator, query, BENCHMARK_REQUESTS);
        long totalDurationMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos);

        // 3. Фіксація метрик
        int peakPlatformThreads = threadBean.getPeakThreadCount();
        long usedHeapMb = (Runtime.getRuntime().totalMemory() - Runtime.getRuntime().freeMemory()) / (1024 * 1024);

        Arrays.sort(latenciesMs);
        long p50 = percentile(latenciesMs, 50);
        long p95 = percentile(latenciesMs, 95);
        long p99 = percentile(latenciesMs, 99);
        double throughput = (BENCHMARK_REQUESTS * 1000.0) / Math.max(1, totalDurationMs);

        System.out.printf("    Завершено за %,d мс | Throughput: %,.1f ops/sec | Peak OS Threads: %d | Heap: %d MB%n%n",
                totalDurationMs, throughput, peakPlatformThreads, usedHeapMb);

        return new BenchmarkMetrics(
                approachName,
                totalDurationMs,
                throughput,
                p50,
                p95,
                p99,
                peakPlatformThreads,
                usedHeapMb
        );
    }

    private static long[] executeConcurrentBatch(
            FlightHotelAggregator aggregator,
            SearchQuery query,
            int requestCount
    ) {
        long[] latencies = new long[requestCount];
        try (ExecutorService clientSimulator = Executors.newVirtualThreadPerTaskExecutor()) {
            List<Callable<Long>> clientTasks = new ArrayList<>(requestCount);
            for (int i = 0; i < requestCount; i++) {
                clientTasks.add(() -> {
                    long reqStart = System.nanoTime();
                    aggregator.aggregateOffers(query);
                    return TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - reqStart);
                });
            }

            List<Future<Long>> futures = clientSimulator.invokeAll(clientTasks);
            for (int i = 0; i < requestCount; i++) {
                latencies[i] = futures.get(i).get();
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new RuntimeException("Benchmark interrupted", e);
        } catch (ExecutionException e) {
            throw new RuntimeException("Benchmark task failed", e.getCause());
        }
        return latencies;
    }

    private static long percentile(long[] sortedValues, int percentile) {
        int index = (int) Math.ceil((percentile / 100.0) * sortedValues.length) - 1;
        return sortedValues[Math.max(0, Math.min(index, sortedValues.length - 1))];
    }

    private static void printComparisonTable(List<BenchmarkMetrics> results) {
        System.out.println("=================================================================================================================");
        System.out.printf("%-36s | %-10s | %-12s | %-7s | %-7s | %-7s | %-12s | %-8s%n",
                "Підхід", "Час (мс)", "Throughput", "p50 мс", "p95 мс", "p99 мс", "Peak Threads", "Heap MB");
        System.out.println("-----------------------------------------------------------------------------------------------------------------");
        for (BenchmarkMetrics m : results) {
            System.out.printf("%-36s | %,10d | %8.1f/s | %7d | %7d | %7d | %12d | %8d%n",
                    m.name(), m.totalTimeMs(), m.throughput(), m.p50Ms(), m.p95Ms(), m.p99Ms(), m.peakThreads(), m.heapMb());
        }
        System.out.println("=================================================================================================================");
    }

    private record BenchmarkMetrics(
            String name,
            long totalTimeMs,
            double throughput,
            long p50Ms,
            long p95Ms,
            long p99Ms,
            int peakThreads,
            long heapMb
    ) {}
}