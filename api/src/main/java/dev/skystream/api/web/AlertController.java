package dev.skystream.api.web;

import dev.skystream.api.model.Alert;
import dev.skystream.api.service.AlertService;
import io.swagger.v3.oas.annotations.Operation;
import java.util.List;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/api/v1")
public class AlertController {

    private final AlertService alerts;

    public AlertController(AlertService alerts) {
        this.alerts = alerts;
    }

    @Operation(summary = "Alerts",
            description = "status = open (default; not yet closed), closed or all. Newest update first.")
    @GetMapping("/alerts")
    public List<Alert> alerts(@RequestParam(name = "status", required = false) String status) {
        return alerts.alerts(status);
    }
}
