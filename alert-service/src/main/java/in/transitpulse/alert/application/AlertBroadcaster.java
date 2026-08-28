package in.transitpulse.alert.application;

import in.transitpulse.alert.web.dto.AlertView;
import java.io.IOException;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

/**
 * Fans alerts out to every browser watching the dashboard, over Server-Sent Events.
 *
 * <p>SSE rather than WebSockets because the traffic is strictly one-way and SSE reconnects on its
 * own. Emitters are held in a copy-on-write list: registrations are rare, broadcasts are frequent,
 * and a broadcast must never see a half-updated list.
 */
@Component
public class AlertBroadcaster {

    private static final Logger log = LoggerFactory.getLogger(AlertBroadcaster.class);

    private static final long EMITTER_TIMEOUT_MS = 30 * 60 * 1000L;

    private final List<SseEmitter> emitters = new CopyOnWriteArrayList<>();

    public SseEmitter register() {
        SseEmitter emitter = new SseEmitter(EMITTER_TIMEOUT_MS);
        emitters.add(emitter);

        emitter.onCompletion(() -> emitters.remove(emitter));
        emitter.onTimeout(() -> {
            emitters.remove(emitter);
            emitter.complete();
        });
        emitter.onError(error -> emitters.remove(emitter));

        log.debug("Dashboard connected; {} listener(s) now attached", emitters.size());
        return emitter;
    }

    public void broadcast(AlertView alert) {
        send("alert", alert);
    }

    /**
     * Keeps idle connections from being closed by proxies, and gives the dashboard something to
     * base its "live" indicator on.
     */
    @Scheduled(fixedRate = 15_000)
    public void heartbeat() {
        if (!emitters.isEmpty()) {
            send("heartbeat", Instant.now().toString());
        }
    }

    private void send(String eventName, Object payload) {
        for (SseEmitter emitter : emitters) {
            try {
                emitter.send(SseEmitter.event().name(eventName).data(payload));
            } catch (IOException | IllegalStateException e) {
                // A browser that navigated away is expected, not exceptional. Drop it quietly.
                emitters.remove(emitter);
            }
        }
    }

    public int listenerCount() {
        return emitters.size();
    }
}
