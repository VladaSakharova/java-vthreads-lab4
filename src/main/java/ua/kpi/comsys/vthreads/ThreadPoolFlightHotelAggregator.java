package ua.kpi.comsys.vthreads;

import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;

public class ThreadPoolFlightHotelAggregator implements FlightHotelAggregator, AutoCloseable {

    private final ExecutorService executorService;
    private final TravelProviderClient providerClient;
    private final boolean ownsExecutor;

    public ThreadPoolFlightHotelAggregator() {
        this(10, new TravelProviderClient());
    }

    public ThreadPoolFlightHotelAggregator(int poolSize, TravelProviderClient providerClient) {
        this.executorService = new ThreadPoolExecutor(
                poolSize,
                poolSize,
                0L,
                TimeUnit.MILLISECONDS,
                new LinkedBlockingQueue<>()
        );
        this.providerClient = providerClient;
        this.ownsExecutor = true;
    }

    public ThreadPoolFlightHotelAggregator(ExecutorService executorService, TravelProviderClient providerClient) {
        this.executorService = executorService;
        this.providerClient = providerClient;
        this.ownsExecutor = false;
    }

    @Override
    public AggregatedResult aggregateOffers(SearchQuery query) {
        SearchQueryValidator.validate(query);
        long startNanos = System.nanoTime();

        List<Callable<List<TravelOffer>>> tasks = TravelProviderClient.DEFAULT_PROVIDERS.stream()
                .map(provider -> (Callable<List<TravelOffer>>) () -> providerClient.fetchOffers(provider, query))
                .toList();

        List<TravelOffer> aggregatedOffers = new ArrayList<>();
        try {
            List<Future<List<TravelOffer>>> futures = executorService.invokeAll(tasks);
            for (Future<List<TravelOffer>> future : futures) {
                try {
                    aggregatedOffers.addAll(future.get());
                } catch (ExecutionException ignored) {
                    // Збій окремого провайдера ігнорується за специфікацією
                }
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new RuntimeException("Aggregation interrupted", e);
        }

        long executionTimeMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos);
        return new AggregatedResult(
                "TRACE-FLIGHT-" + UUID.randomUUID(),
                query,
                List.copyOf(aggregatedOffers),
                executionTimeMs
        );
    }

    @Override
    public void close() {
        if (ownsExecutor) {
            executorService.shutdown();
        }
    }
}