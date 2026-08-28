package in.transitpulse.alert.web;

import in.transitpulse.alert.domain.CommuterSubscription;
import in.transitpulse.alert.domain.CommuterSubscriptionRepository;
import in.transitpulse.alert.web.dto.SubscriptionRequest;
import in.transitpulse.alert.web.dto.SubscriptionView;
import jakarta.validation.Valid;
import java.time.Instant;
import java.util.List;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;

@RestController
@RequestMapping("/api/subscriptions")
public class SubscriptionController {

    private final CommuterSubscriptionRepository subscriptions;

    public SubscriptionController(CommuterSubscriptionRepository subscriptions) {
        this.subscriptions = subscriptions;
    }

    @GetMapping
    public List<SubscriptionView> forCommuter(@RequestParam String commuter) {
        return subscriptions.findByCommuterNameIgnoreCaseOrderByCreatedAtDesc(commuter.trim())
                .stream()
                .map(SubscriptionView::from)
                .toList();
    }

    @PostMapping
    public ResponseEntity<SubscriptionView> create(@Valid @RequestBody SubscriptionRequest request) {
        String commuter = request.commuterName().trim();
        String routeNo = request.routeNo().trim().toUpperCase();

        if (subscriptions.existsByCommuterNameIgnoreCaseAndRouteNoIgnoreCase(commuter, routeNo)) {
            throw new ResponseStatusException(HttpStatus.CONFLICT,
                    "You are already watching route " + routeNo);
        }

        CommuterSubscription saved = subscriptions.save(
                new CommuterSubscription(commuter, routeNo, request.level(), Instant.now()));

        return ResponseEntity.status(HttpStatus.CREATED).body(SubscriptionView.from(saved));
    }

    @DeleteMapping("/{id}")
    public ResponseEntity<Void> delete(@PathVariable long id) {
        if (!subscriptions.existsById(id)) {
            return ResponseEntity.notFound().build();
        }
        subscriptions.deleteById(id);
        return ResponseEntity.noContent().build();
    }
}
