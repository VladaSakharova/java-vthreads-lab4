package ua.kpi.comsys.vthreads;

import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

public class VirtualThreadsFlightHotelAggregator implements FlightHotelAggregator {

    private final TravelProviderClient providerClient;

    public VirtualThreadsFlightHotelAggregator() {
        this(new TravelProviderClient());
    }

    public VirtualThreadsFlightHotelAggregator(TravelProviderClient providerClient) {
        this.providerClient = providerClient;
    }

    @Override
    public AggregatedResult aggregateOffers(SearchQuery query) {
        SearchQueryValidator.validate(query);
        long startNanos = System.nanoTime();

        List<TravelOffer> aggregatedOffers = new ArrayList<>();

        try (ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor()) {
            List<Future<List<TravelOffer>>> futures = TravelProviderClient.DEFAULT_PROVIDERS.stream()
                    .map(provider -> executor.submit(() -> providerClient.fetchOffers(provider, query)))
                    .toList();

            for (Future<List<TravelOffer>> future : futures) {
                try {
                    aggregatedOffers.addAll(future.get());
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new RuntimeException("Virtual thread aggregation interrupted", e);
                } catch (ExecutionException ignored) {
                    // Збій окремого провайдера ігнорується за специфікацією
                }
            }
        }

        long executionTimeMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos);
        return new AggregatedResult(
                "TRACE-FLIGHT-" + UUID.randomUUID(),
                query,
                List.copyOf(aggregatedOffers),
                executionTimeMs
        );
    }
}