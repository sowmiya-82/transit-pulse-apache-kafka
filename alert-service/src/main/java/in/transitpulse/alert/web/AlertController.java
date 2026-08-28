package in.transitpulse.alert.web;

import in.transitpulse.alert.application.AlertBroadcaster;
import in.transitpulse.alert.domain.AlertHistoryRepository;
import in.transitpulse.alert.web.dto.AlertView;
import java.util.List;
import org.springframework.data.domain.PageRequest;
import org.springframework.http.MediaType;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

@RestController
@RequestMapping("/api/alerts")
public class AlertController {

    private static final int MAX_PAGE_SIZE = 200;

    private final AlertHistoryRepository alertHistory;
    private final AlertBroadcaster broadcaster;

    public AlertController(AlertHistoryRepository alertHistory, AlertBroadcaster broadcaster) {
        this.alertHistory = alertHistory;
        this.broadcaster = broadcaster;
    }

    /** Backfills the dashboard on load, before the live stream takes over. */
    @GetMapping("/recent")
    public List<AlertView> recent(@RequestParam(defaultValue = "50") int limit,
                                  @RequestParam(required = false) String routeNo) {
        PageRequest page = PageRequest.of(0, Math.clamp(limit, 1, MAX_PAGE_SIZE));

        var alerts = routeNo == null || routeNo.isBlank()
                ? alertHistory.findAllByOrderByTriggeredAtDesc(page)
                : alertHistory.findByRouteNoOrderByTriggeredAtDesc(routeNo.trim(), page);

        return alerts.stream().map(AlertView::from).toList();
    }

    @GetMapping(value = "/stream", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    public SseEmitter stream() {
        return broadcaster.register();
    }

    @GetMapping("/listeners")
    public int listeners() {
        return broadcaster.listenerCount();
    }
}
