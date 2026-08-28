package in.transitpulse.common;

import in.transitpulse.events.DelayLevel;

/**
 * Turns an average delay into the bucket a commuter actually reacts to.
 *
 * <p>The thresholds are deliberately generous for a city where a five-minute variance is inside
 * normal traffic noise: alerting on that would train users to ignore the alerts.
 */
public final class DelayClassifier {

    public static final int MINOR_THRESHOLD_SECONDS = 5 * 60;
    public static final int MODERATE_THRESHOLD_SECONDS = 10 * 60;
    public static final int SEVERE_THRESHOLD_SECONDS = 20 * 60;

    private DelayClassifier() {
    }

    public static DelayLevel classify(double avgDelaySeconds) {
        if (avgDelaySeconds < MINOR_THRESHOLD_SECONDS) {
            return DelayLevel.ON_TIME;
        }
        if (avgDelaySeconds < MODERATE_THRESHOLD_SECONDS) {
            return DelayLevel.MINOR;
        }
        if (avgDelaySeconds < SEVERE_THRESHOLD_SECONDS) {
            return DelayLevel.MODERATE;
        }
        return DelayLevel.SEVERE;
    }

    /** True when the level is worth pushing to a commuter rather than merely recording. */
    public static boolean isAlertworthy(DelayLevel level) {
        return level == DelayLevel.MODERATE || level == DelayLevel.SEVERE;
    }
}
