package ua.kpi.comsys.vthreads;

import java.time.LocalDate;
import java.util.regex.Pattern;

public final class SearchQueryValidator {

    private static final Pattern IATA_PATTERN = Pattern.compile("^[A-Z]{3}$");

    private SearchQueryValidator() {}

    public static void validate(SearchQuery query) {
        if (query == null) {
            throw new IllegalArgumentException("SearchQuery cannot be null");
        }
        if (query.origin() == null || !IATA_PATTERN.matcher(query.origin()).matches()) {
            throw new IllegalArgumentException("Origin must be a 3-letter uppercase IATA code");
        }
        if (query.destination() == null || !IATA_PATTERN.matcher(query.destination()).matches()) {
            throw new IllegalArgumentException("Destination must be a 3-letter uppercase IATA code");
        }
        if (query.origin().equals(query.destination())) {
            throw new IllegalArgumentException("Destination must not equal origin");
        }
        if (query.date() == null) {
            throw new IllegalArgumentException("Date cannot be null");
        }

        LocalDate today = LocalDate.now();
        LocalDate maxDate = today.plusYears(1);
        if (query.date().isBefore(today) || query.date().isAfter(maxDate)) {
            throw new IllegalArgumentException("Date must be between today and one year in the future");
        }
    }
}