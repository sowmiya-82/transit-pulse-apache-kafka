package in.transitpulse.alert.domain;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.GeneratedValue;
import jakarta.persistence.GenerationType;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import java.time.Instant;

/**
 * A delay alert as delivered to commuters, kept for history and for the dashboard's initial load.
 *
 * <p>{@code alertId} carries a unique constraint, and that is the whole idempotency strategy.
 * Kafka gives at-least-once delivery, so this row can be attempted twice — after a rebalance, a
 * retry, or a replay. The database refuses the duplicate rather than the code trying to remember
 * what it has already seen.
 */
@Entity
@Table(name = "alert_history")
public class AlertHistory {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    @Column(name = "alert_id", nullable = false, unique = true, length = 128)
    private String alertId;

    @Column(name = "route_id", nullable = false)
    private long routeId;

    @Column(name = "route_no", nullable = false, length = 64)
    private String routeNo;

    @Column(name = "route_name")
    private String routeName;

    @Column(name = "delay_level", nullable = false, length = 32)
    private String delayLevel;

    @Column(name = "avg_delay_seconds", nullable = false)
    private double avgDelaySeconds;

    @Column(name = "max_delay_seconds", nullable = false)
    private int maxDelaySeconds;

    @Column(name = "active_vehicles", nullable = false)
    private int activeVehicles;

    @Column(name = "headline", nullable = false, length = 512)
    private String headline;

    @Column(name = "window_start", nullable = false)
    private Instant windowStart;

    @Column(name = "window_end", nullable = false)
    private Instant windowEnd;

    @Column(name = "triggered_at", nullable = false)
    private Instant triggeredAt;

    @Column(name = "received_at", nullable = false)
    private Instant receivedAt;

    protected AlertHistory() {
        // Required by JPA.
    }

    public AlertHistory(String alertId, long routeId, String routeNo, String routeName, String delayLevel,
                        double avgDelaySeconds, int maxDelaySeconds, int activeVehicles, String headline,
                        Instant windowStart, Instant windowEnd, Instant triggeredAt, Instant receivedAt) {
        this.alertId = alertId;
        this.routeId = routeId;
        this.routeNo = routeNo;
        this.routeName = routeName;
        this.delayLevel = delayLevel;
        this.avgDelaySeconds = avgDelaySeconds;
        this.maxDelaySeconds = maxDelaySeconds;
        this.activeVehicles = activeVehicles;
        this.headline = headline;
        this.windowStart = windowStart;
        this.windowEnd = windowEnd;
        this.triggeredAt = triggeredAt;
        this.receivedAt = receivedAt;
    }

    public Long getId() {
        return id;
    }

    public String getAlertId() {
        return alertId;
    }

    public long getRouteId() {
        return routeId;
    }

    public String getRouteNo() {
        return routeNo;
    }

    public String getRouteName() {
        return routeName;
    }

    public String getDelayLevel() {
        return delayLevel;
    }

    public double getAvgDelaySeconds() {
        return avgDelaySeconds;
    }

    public int getMaxDelaySeconds() {
        return maxDelaySeconds;
    }

    public int getActiveVehicles() {
        return activeVehicles;
    }

    public String getHeadline() {
        return headline;
    }

    public Instant getWindowStart() {
        return windowStart;
    }

    public Instant getWindowEnd() {
        return windowEnd;
    }

    public Instant getTriggeredAt() {
        return triggeredAt;
    }

    public Instant getReceivedAt() {
        return receivedAt;
    }
}
