package in.transitpulse.alert.application;

import in.transitpulse.alert.domain.AlertHistory;
import in.transitpulse.alert.domain.AlertHistoryRepository;
import in.transitpulse.alert.domain.CommuterSubscription;
import in.transitpulse.alert.domain.CommuterSubscriptionRepository;
import in.transitpulse.alert.web.dto.AlertView;
import in.transitpulse.common.Topics;
import in.transitpulse.events.DelayAlert;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import java.time.Instant;
import java.util.List;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

/**
 * Consumes delay alerts, records them, and notifies whoever asked to be told.
 *
 * <p>The handler is idempotent by construction. Kafka guarantees at-least-once delivery, so the
 * same alert can arrive twice; the unique constraint on {@code alert_id} makes the second attempt a
 * no-op instead of a duplicate notification. That is the practical answer to "exactly-once" at the
 * edge of the system, where an external side effect (telling a person) cannot be rolled back.
 */
@Component
public class DelayAlertListener {

    private static final Logger log = LoggerFactory.getLogger(DelayAlertListener.class);

    private final AlertHistoryRepository alertHistory;
    private final CommuterSubscriptionRepository subscriptions;
    private final AlertBroadcaster broadcaster;
    private final Counter consumed;
    private final Counter duplicates;
    private final Counter notified;

    public DelayAlertListener(AlertHistoryRepository alertHistory,
                              CommuterSubscriptionRepository subscriptions,
                              AlertBroadcaster broadcaster,
                              MeterRegistry meters) {
        this.alertHistory = alertHistory;
        this.subscriptions = subscriptions;
        this.broadcaster = broadcaster;
        this.consumed = Counter.builder("transit.alerts.consumed").register(meters);
        this.duplicates = Counter.builder("transit.alerts.duplicates").register(meters);
        this.notified = Counter.builder("transit.alerts.notifications").register(meters);
    }

    @KafkaListener(
            topics = Topics.DELAY_ALERTS,
            groupId = "${transit.alert.consumer-group}",
            containerFactory = "alertListenerContainerFactory")
    @Transactional
    public void onDelayAlert(DelayAlert alert) {
        consumed.increment();

        if (alertHistory.existsByAlertId(alert.getAlertId())) {
            duplicates.increment();
            log.debug("Alert {} already recorded; skipping", alert.getAlertId());
            return;
        }

        try {
            alertHistory.save(toEntity(alert));
        } catch (DataIntegrityViolationException e) {
            // Two consumers raced on the same alert. The constraint did its job; nothing to do.
            duplicates.increment();
            log.debug("Alert {} was recorded concurrently; skipping", alert.getAlertId());
            return;
        }

        AlertView view = AlertView.from(alert);
        broadcaster.broadcast(view);
        notifySubscribers(alert);
    }

    /**
     * Matching is by public route label rather than internal route id, because a commuter thinks in
     * terms of "the 29C" and does not care that up and down are separate ids upstream.
     */
    private void notifySubscribers(DelayAlert alert) {
        List<CommuterSubscription> watchers = subscriptions.findByRouteNoIgnoreCase(alert.getRouteNo());
        for (CommuterSubscription watcher : watchers) {
            if (watcher.matches(alert.getDelayLevel())) {
                notified.increment();
                // A real deployment would hand off to push, SMS or email here. Logging keeps the
                // project honest about where that boundary is instead of faking a delivery channel.
                log.info("Notify {}: {}", watcher.getCommuterName(), alert.getHeadline());
            }
        }
    }

    private AlertHistory toEntity(DelayAlert alert) {
        return new AlertHistory(
                alert.getAlertId(),
                alert.getRouteId(),
                alert.getRouteNo(),
                alert.getRouteName(),
                alert.getDelayLevel().name(),
                alert.getAvgDelaySeconds(),
                alert.getMaxDelaySeconds(),
                alert.getActiveVehicles(),
                alert.getHeadline(),
                alert.getWindowStart(),
                alert.getWindowEnd(),
                alert.getTriggeredAt(),
                Instant.now());
    }
}
