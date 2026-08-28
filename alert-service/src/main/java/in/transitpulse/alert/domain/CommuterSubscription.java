package in.transitpulse.alert.domain;

import in.transitpulse.events.DelayLevel;
import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.GeneratedValue;
import jakarta.persistence.GenerationType;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import jakarta.persistence.UniqueConstraint;
import java.time.Instant;

/**
 * "Tell me when route 29C is badly delayed."
 *
 * <p>The minimum level is what stops this being a nuisance: a commuter who only cares about
 * serious disruption is not woken up for a four-minute wobble.
 */
@Entity
@Table(name = "commuter_subscription",
        uniqueConstraints = @UniqueConstraint(columnNames = {"commuter_name", "route_no"}))
public class CommuterSubscription {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    @Column(name = "commuter_name", nullable = false, length = 128)
    private String commuterName;

    @Column(name = "route_no", nullable = false, length = 64)
    private String routeNo;

    @Column(name = "minimum_level", nullable = false, length = 32)
    private String minimumLevel;

    @Column(name = "created_at", nullable = false)
    private Instant createdAt;

    protected CommuterSubscription() {
        // Required by JPA.
    }

    public CommuterSubscription(String commuterName, String routeNo, DelayLevel minimumLevel, Instant createdAt) {
        this.commuterName = commuterName;
        this.routeNo = routeNo;
        this.minimumLevel = minimumLevel.name();
        this.createdAt = createdAt;
    }

    /** True when an alert at this level is severe enough for this subscriber to hear about it. */
    public boolean matches(DelayLevel level) {
        return severityOf(level) >= severityOf(DelayLevel.valueOf(minimumLevel));
    }

    private static int severityOf(DelayLevel level) {
        return switch (level) {
            case SEVERE -> 3;
            case MODERATE -> 2;
            case MINOR -> 1;
            case ON_TIME, UNKNOWN -> 0;
        };
    }

    public Long getId() {
        return id;
    }

    public String getCommuterName() {
        return commuterName;
    }

    public String getRouteNo() {
        return routeNo;
    }

    public String getMinimumLevel() {
        return minimumLevel;
    }

    public Instant getCreatedAt() {
        return createdAt;
    }
}
