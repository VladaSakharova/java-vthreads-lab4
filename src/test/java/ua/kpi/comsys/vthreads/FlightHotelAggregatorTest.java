package ua.kpi.comsys.vthreads;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.math.BigDecimal;
import java.time.LocalDate;
import java.util.List;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

class FlightHotelAggregatorTest {

    private final SearchQuery validQuery = new SearchQuery("KBP", "LHR", LocalDate.now().plusDays(14));

    @Test
    @Timeout(value = 2, unit = TimeUnit.SECONDS)
    void allImplementations_ValidQuery_AggregateOffersConcurrently() {
        // Три провайдери по 300 мс кожен мають виконатися паралельно (~300-450 мс, а не 900+ мс)
        TravelProviderClient fastReliableClient = new TravelProviderClient(300, 300, 0.0);

        try (ThreadPoolFlightHotelAggregator threadPoolAgg = new ThreadPoolFlightHotelAggregator(3, fastReliableClient)) {
            List<FlightHotelAggregator> aggregators = List.of(
                    threadPoolAgg,
                    new CompletableFutureFlightHotelAggregator(java.util.concurrent.Executors.newFixedThreadPool(3), fastReliableClient),
                    new VirtualThreadsFlightHotelAggregator(fastReliableClient)
            );

            for (FlightHotelAggregator aggregator : aggregators) {
                AggregatedResult result = aggregator.aggregateOffers(validQuery);

                assertNotNull(result);
                assertTrue(result.traceId().startsWith("TRACE-FLIGHT-"));
                assertEquals(validQuery, result.query());
                // 3 провайдери * 2 пропозиції (переліт + готель) = 6 пропозицій
                assertEquals(6, result.offers().size());
                assertTrue(result.executionTimeMs() < 600,
                        "Expected parallel execution under 600ms, but took: " + result.executionTimeMs());

                for (TravelOffer offer : result.offers()) {
                    assertTrue(offer.price().compareTo(new BigDecimal("50.00")) >= 0);
                    assertTrue(offer.price().compareTo(new BigDecimal("2500.00")) <= 0);
                    assertTrue(offer.rating() >= 1.0 && offer.rating() <= 5.0);
                }
            }
        }
    }

    @Test
    void aggregateOffers_AllProvidersFail_ReturnsEmptyOffersGracefully() {
        TravelProviderClient failingClient = new TravelProviderClient(10, 10, 1.0);
        FlightHotelAggregator aggregator = new VirtualThreadsFlightHotelAggregator(failingClient);

        AggregatedResult result = aggregator.aggregateOffers(validQuery);

        assertNotNull(result);
        assertTrue(result.traceId().startsWith("TRACE-FLIGHT-"));
        assertTrue(result.offers().isEmpty());
    }

    @Test
    void aggregateOffers_InvalidQueries_ThrowsIllegalArgumentException() {
        FlightHotelAggregator aggregator = new VirtualThreadsFlightHotelAggregator(new TravelProviderClient(1, 1, 0.0));
        LocalDate validDate = LocalDate.now().plusDays(5);

        // null query
        assertThrows(IllegalArgumentException.class, () -> aggregator.aggregateOffers(null));

        // Invalid origin IATA
        assertThrows(IllegalArgumentException.class,
                () -> aggregator.aggregateOffers(new SearchQuery(null, "LHR", validDate)));
        assertThrows(IllegalArgumentException.class,
                () -> aggregator.aggregateOffers(new SearchQuery("kbp", "LHR", validDate)));
        assertThrows(IllegalArgumentException.class,
                () -> aggregator.aggregateOffers(new SearchQuery("KYIV", "LHR", validDate)));

        // Invalid destination IATA or equal to origin
        assertThrows(IllegalArgumentException.class,
                () -> aggregator.aggregateOffers(new SearchQuery("KBP", null, validDate)));
        assertThrows(IllegalArgumentException.class,
                () -> aggregator.aggregateOffers(new SearchQuery("KBP", "lhr", validDate)));
        assertThrows(IllegalArgumentException.class,
                () -> aggregator.aggregateOffers(new SearchQuery("KBP", "KBP", validDate)));

        // Invalid date (null, past, or > 1 year in the future)
        assertThrows(IllegalArgumentException.class,
                () -> aggregator.aggregateOffers(new SearchQuery("KBP", "LHR", null)));
        assertThrows(IllegalArgumentException.class,
                () -> aggregator.aggregateOffers(new SearchQuery("KBP", "LHR", LocalDate.now().minusDays(1))));
        assertThrows(IllegalArgumentException.class,
                () -> aggregator.aggregateOffers(new SearchQuery("KBP", "LHR", LocalDate.now().plusYears(1).plusDays(1))));
    }
}