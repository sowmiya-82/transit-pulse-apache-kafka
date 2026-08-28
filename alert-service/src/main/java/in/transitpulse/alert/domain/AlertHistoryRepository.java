package in.transitpulse.alert.domain;

import java.util.List;
import org.springframework.data.domain.Pageable;
import org.springframework.data.jpa.repository.JpaRepository;

public interface AlertHistoryRepository extends JpaRepository<AlertHistory, Long> {

    boolean existsByAlertId(String alertId);

    List<AlertHistory> findAllByOrderByTriggeredAtDesc(Pageable pageable);

    List<AlertHistory> findByRouteNoOrderByTriggeredAtDesc(String routeNo, Pageable pageable);
}
