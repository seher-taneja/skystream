package dev.skystream.api.service;

import dev.skystream.api.model.Alert;
import dev.skystream.api.store.HistoryStore;
import java.util.List;
import org.springframework.stereotype.Service;

/** Alerts written by the detectors, read from the alerts table. */
@Service
public class AlertService {

    private final HistoryStore history;
    private final InputRules rules;

    public AlertService(HistoryStore history, InputRules rules) {
        this.history = history;
        this.rules = rules;
    }

    public List<Alert> alerts(String rawStatus) {
        return history.alerts(rules.alertStatus(rawStatus), rules.limits().maxAlerts());
    }
}
