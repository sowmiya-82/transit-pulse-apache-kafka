package in.transitpulse.alert.domain;

import java.util.List;
import org.springframework.data.jpa.repository.JpaRepository;

public interface CommuterSubscriptionRepository extends JpaRepository<CommuterSubscription, Long> {

    List<CommuterSubscription> findByCommuterNameIgnoreCaseOrderByCreatedAtDesc(String commuterName);

    List<CommuterSubscription> findByRouteNoIgnoreCase(String routeNo);

    boolean existsByCommuterNameIgnoreCaseAndRouteNoIgnoreCase(String commuterName, String routeNo);
}
