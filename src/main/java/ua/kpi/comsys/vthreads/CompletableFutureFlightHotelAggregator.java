package ua.kpi.comsys.vthreads;

import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executor;
import java.util.concurrent.ForkJoinPool;
import java.util.concurrent.TimeUnit;

public class CompletableFutureFlightHotelAggregator implements FlightHotelAggregator {

    private final Executor executor;
    private final TravelProviderClient providerClient;

    public CompletableFutureFlightHotelAggregator() {
        this(ForkJoinPool.commonPool(), new TravelProviderClient());
    }

    public CompletableFutureFlightHotelAggregator(Executor executor, TravelProviderClient providerClient) {
        this.executor = executor;
        this.providerClient = providerClient;
    }

    @Override
    public AggregatedResult aggregateOffers(SearchQuery query) {
        SearchQueryValidator.validate(query);
        long startNanos = System.nanoTime();

        List<CompletableFuture<List<TravelOffer>>> futures = TravelProviderClient.DEFAULT_PROVIDERS.stream()
                .map(provider -> CompletableFuture
                        .supplyAsync(() -> providerClient.fetchOffers(provider, query), executor)
                        .exceptionally(ex -> List.of()))
                .toList();

        CompletableFuture.allOf(futures.toArray(new CompletableFuture[0])).join();

        List<TravelOffer> aggregatedOffers = futures.stream()
                .map(CompletableFuture::join)
                .flatMap(List::stream)
                .toList();

        long executionTimeMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos);
        return new AggregatedResult(
                "TRACE-FLIGHT-" + UUID.randomUUID(),
                query,
                aggregatedOffers,
                executionTimeMs
        );
    }
}