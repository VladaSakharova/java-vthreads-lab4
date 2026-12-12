package ua.kpi.comsys.vthreads;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.util.List;
import java.util.concurrent.ThreadLocalRandom;

public class TravelProviderClient {

    public static final List<String> DEFAULT_PROVIDERS = List.of("SkyScanner", "Booking", "Expedia");

    private final int minDelayMs;
    private final int maxDelayMs;
    private final double failureProbability;

    public TravelProviderClient() {
        this(200, 800, 0.15);
    }

    public TravelProviderClient(int minDelayMs, int maxDelayMs, double failureProbability) {
        this.minDelayMs = minDelayMs;
        this.maxDelayMs = maxDelayMs;
        this.failureProbability = failureProbability;
    }

    public List<TravelOffer> fetchOffers(String providerName, SearchQuery query) {
        ThreadLocalRandom random = ThreadLocalRandom.current();

        int delayMs = (minDelayMs == maxDelayMs)
                ? minDelayMs
                : random.nextInt(minDelayMs, maxDelayMs + 1);

        try {
            Thread.sleep(delayMs);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new RuntimeException("Provider request interrupted: " + providerName, e);
        }

        if (random.nextDouble() < failureProbability) {
            throw new RuntimeException("Provider timeout");
        }

        BigDecimal flightPrice = BigDecimal.valueOf(random.nextDouble(50.0, 2500.0))
                .setScale(2, RoundingMode.HALF_UP);
        double flightRating = Math.round(random.nextDouble(1.0, 5.0) * 10.0) / 10.0;

        BigDecimal hotelPrice = BigDecimal.valueOf(random.nextDouble(50.0, 2500.0))
                .setScale(2, RoundingMode.HALF_UP);
        double hotelRating = Math.round(random.nextDouble(1.0, 5.0) * 10.0) / 10.0;

        return List.of(
                new TravelOffer(
                        providerName,
                        flightPrice,
                        flightRating,
                        String.format("%s -> %s (%s) Flight", query.origin(), query.destination(), query.date())
                ),
                new TravelOffer(
                        providerName,
                        hotelPrice,
                        hotelRating,
                        String.format("%s Hotel stay (%s)", query.destination(), query.date())
                )
        );
    }
}