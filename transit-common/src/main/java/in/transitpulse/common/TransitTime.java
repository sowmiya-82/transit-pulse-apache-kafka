package in.transitpulse.common;

import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.ZoneId;
import java.time.ZonedDateTime;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeParseException;
import java.util.Optional;

/**
 * Time handling for the MTC feed, which speaks local wall-clock time with no zone or date attached.
 *
 * <p>Everything Kafka stores is UTC epoch millis. Everything the upstream API hands us is
 * {@code "22-08-2026 22:46:43"} or a bare {@code "19:56"}. This class is the only place that
 * conversion happens, so the ambiguity is resolved once instead of in every service.
 */
public final class TransitTime {

    /** Chennai runs on IST year-round, so there is no DST gap to reason about. */
    public static final ZoneId ZONE = ZoneId.of("Asia/Kolkata");

    private static final DateTimeFormatter TIMESTAMP = DateTimeFormatter.ofPattern("dd-MM-yyyy HH:mm:ss");
    private static final DateTimeFormatter TIMESTAMP_NO_SECONDS = DateTimeFormatter.ofPattern("dd-MM-yyyy HH:mm");

    /** Half a day, in minutes: the pivot for deciding whether a comparison crossed midnight. */
    private static final int HALF_DAY_MINUTES = 720;
    private static final int DAY_MINUTES = 1440;

    private TransitTime() {
    }

    /** Parses {@code "22-08-2026 22:46:43"} into an instant, tolerating a missing seconds component. */
    public static Optional<Instant> parseTimestamp(String raw) {
        if (raw == null || raw.isBlank()) {
            return Optional.empty();
        }
        String trimmed = raw.trim();
        for (DateTimeFormatter format : new DateTimeFormatter[]{TIMESTAMP, TIMESTAMP_NO_SECONDS}) {
            try {
                return Optional.of(LocalDateTime.parse(trimmed, format).atZone(ZONE).toInstant());
            } catch (DateTimeParseException ignored) {
                // Try the next known shape before giving up.
            }
        }
        return Optional.empty();
    }

    /** Parses a bare {@code "19:56"} into minutes past local midnight. */
    public static Optional<Integer> parseMinuteOfDay(String raw) {
        if (raw == null || raw.isBlank()) {
            return Optional.empty();
        }
        try {
            LocalTime time = LocalTime.parse(raw.trim(), DateTimeFormatter.ofPattern("H:mm"));
            return Optional.of(time.getHour() * 60 + time.getMinute());
        } catch (DateTimeParseException e) {
            return Optional.empty();
        }
    }

    /**
     * Delay in seconds between a timetabled and an observed arrival, both expressed as minutes past
     * midnight.
     *
     * <p>A bus scheduled at 23:55 that arrives at 00:10 is fifteen minutes late, not 1425 minutes
     * early. Any difference beyond half a day is therefore treated as a midnight crossing and
     * folded back into range.
     */
    public static int delaySeconds(int scheduledMinuteOfDay, int actualMinuteOfDay) {
        int difference = actualMinuteOfDay - scheduledMinuteOfDay;
        if (difference < -HALF_DAY_MINUTES) {
            difference += DAY_MINUTES;
        } else if (difference > HALF_DAY_MINUTES) {
            difference -= DAY_MINUTES;
        }
        return difference * 60;
    }

    /** The operating day an observation belongs to, in Chennai local time. */
    public static LocalDate serviceDate(Instant observedAt) {
        return observedAt.atZone(ZONE).toLocalDate();
    }

    /**
     * Turns a bare clock time such as {@code "20:17"} into the actual instant that arrival
     * happened, using the observation as an anchor.
     *
     * <p>The feed gives arrival times with no date attached, and it keeps re-serving a completed
     * trip for hours, so "20:17" can be seen at 23:57 the same evening — or just after midnight,
     * when the naive reading would place the arrival in the future. The rule is simply that a bus
     * cannot arrive somewhere after we were told it already had: take the clock time on the
     * observation's own local date, and if that lands in the future, it belongs to the day before.
     *
     * @param tolerance slack for clock skew between the on-board device and the platform
     */
    public static Instant resolveArrivalInstant(Instant observedAt, int actualMinuteOfDay, Duration tolerance) {
        ZonedDateTime observedLocal = observedAt.atZone(ZONE);
        ZonedDateTime candidate = observedLocal.toLocalDate()
                .atStartOfDay(ZONE)
                .plusMinutes(actualMinuteOfDay);

        if (candidate.isAfter(observedLocal.plus(tolerance))) {
            candidate = candidate.minusDays(1);
        }
        return candidate.toInstant();
    }

    /** Five minutes of slack, which comfortably covers the skew seen on these devices. */
    public static Instant resolveArrivalInstant(Instant observedAt, int actualMinuteOfDay) {
        return resolveArrivalInstant(observedAt, actualMinuteOfDay, Duration.ofMinutes(5));
    }

    public static String formatClock(Instant instant) {
        return instant.atZone(ZONE).toLocalTime().withSecond(0).withNano(0).toString();
    }
}
