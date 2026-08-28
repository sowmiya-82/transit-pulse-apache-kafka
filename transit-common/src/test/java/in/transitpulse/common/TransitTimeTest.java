package in.transitpulse.common;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Instant;
import java.time.LocalDate;
import java.time.ZonedDateTime;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

class TransitTimeTest {

    @Nested
    @DisplayName("parsing upstream timestamps")
    class Parsing {

        @Test
        void parsesTheFormatTheFeedActuallyUses() {
            Instant parsed = TransitTime.parseTimestamp("22-08-2026 22:46:43").orElseThrow();

            ZonedDateTime chennaiTime = parsed.atZone(TransitTime.ZONE);
            assertThat(chennaiTime.getDayOfMonth()).isEqualTo(22);
            assertThat(chennaiTime.getMonthValue()).isEqualTo(8);
            assertThat(chennaiTime.getHour()).isEqualTo(22);
            assertThat(chennaiTime.getMinute()).isEqualTo(46);
        }

        @Test
        void toleratesAMissingSecondsComponent() {
            assertThat(TransitTime.parseTimestamp("22-08-2026 22:46")).isPresent();
        }

        @Test
        void returnsEmptyRatherThanThrowingOnGarbage() {
            assertThat(TransitTime.parseTimestamp("not a timestamp")).isEmpty();
            assertThat(TransitTime.parseTimestamp("")).isEmpty();
            assertThat(TransitTime.parseTimestamp(null)).isEmpty();
        }

        @Test
        void parsesBareClockTimesIntoMinutesPastMidnight() {
            assertThat(TransitTime.parseMinuteOfDay("19:56")).contains(19 * 60 + 56);
            assertThat(TransitTime.parseMinuteOfDay("0:05")).contains(5);
            assertThat(TransitTime.parseMinuteOfDay("23:59")).contains(1439);
        }

        @Test
        void treatsAnEmptyArrivalTimeAsAbsent() {
            // The feed sends "" for stops a bus has not reached yet.
            assertThat(TransitTime.parseMinuteOfDay("")).isEmpty();
        }
    }

    @Nested
    @DisplayName("delay arithmetic")
    class Delay {

        @Test
        void countsAnOrdinaryLateArrival() {
            int scheduled = 19 * 60 + 56;
            int actual = 20 * 60 + 17;

            assertThat(TransitTime.delaySeconds(scheduled, actual)).isEqualTo(21 * 60);
        }

        @Test
        void reportsAnEarlyBusAsNegative() {
            int scheduled = 8 * 60;
            int actual = 7 * 60 + 55;

            assertThat(TransitTime.delaySeconds(scheduled, actual)).isEqualTo(-5 * 60);
        }

        @Test
        void treatsAMidnightCrossingAsFifteenMinutesLateNotADayEarly() {
            // The case that silently poisons naive implementations: 23:55 scheduled, 00:10 actual.
            int scheduled = 23 * 60 + 55;
            int actual = 10;

            assertThat(TransitTime.delaySeconds(scheduled, actual)).isEqualTo(15 * 60);
        }

        @Test
        void handlesAnEarlyBusThatCrossesMidnightBackwards() {
            int scheduled = 5;        // 00:05
            int actual = 23 * 60 + 50; // 23:50 the previous day
            assertThat(TransitTime.delaySeconds(scheduled, actual)).isEqualTo(-15 * 60);
        }
    }

    @Nested
    @DisplayName("resolving a bare arrival time to a real instant")
    class ArrivalInstant {

        @Test
        void placesTheArrivalEarlierOnTheSameDayAsTheObservation() {
            // Seen at 23:57 IST, having arrived at 20:17 the same evening.
            Instant observedAt = Instant.parse("2026-08-22T18:27:00Z"); // 23:57 IST
            int arrivedAtMinuteOfDay = 20 * 60 + 17;

            Instant arrivedAt = TransitTime.resolveArrivalInstant(observedAt, arrivedAtMinuteOfDay);

            assertThat(arrivedAt).isEqualTo(Instant.parse("2026-08-22T14:47:00Z")); // 20:17 IST
            assertThat(arrivedAt).isBefore(observedAt);
        }

        @Test
        void rollsBackToThePreviousDayWhenTheClockTimeWouldBeInTheFuture() {
            // Just after midnight, still being told about a bus that arrived at 22:30 yesterday.
            Instant observedAt = Instant.parse("2026-08-22T18:40:00Z"); // 00:10 IST on the 23rd
            int arrivedAtMinuteOfDay = 22 * 60 + 30;

            Instant arrivedAt = TransitTime.resolveArrivalInstant(observedAt, arrivedAtMinuteOfDay);

            // 22:30 IST on the 22nd, not on the 23rd, which has not happened yet.
            assertThat(arrivedAt).isEqualTo(Instant.parse("2026-08-22T17:00:00Z"));
            assertThat(arrivedAt).isBefore(observedAt);
        }

        @Test
        void allowsSmallClockSkewWithoutRollingBackADay() {
            // Device reports an arrival a minute "after" the observation; that is skew, not a
            // reason to claim the bus arrived a day earlier.
            Instant observedAt = Instant.parse("2026-08-22T14:47:00Z"); // 20:17 IST
            int arrivedAtMinuteOfDay = 20 * 60 + 18;                     // 20:18 IST

            Instant arrivedAt = TransitTime.resolveArrivalInstant(observedAt, arrivedAtMinuteOfDay);

            assertThat(arrivedAt).isEqualTo(Instant.parse("2026-08-22T14:48:00Z"));
        }
    }

    @Test
    void derivesTheServiceDateInChennaiLocalTime() {
        // 18:45 UTC is 00:15 the next day in Chennai, so the service date must roll over.
        Instant lateNightUtc = Instant.parse("2026-08-22T18:45:00Z");

        assertThat(TransitTime.serviceDate(lateNightUtc)).isEqualTo(LocalDate.of(2026, 8, 23));
    }
}
