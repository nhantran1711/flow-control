package io.flowcontrol.api;

import io.flowcontrol.control.Controller;
import java.util.List;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

/** GET /controller: what the control loop saw on its latest tick, and the decisions it made. */
@RestController
@RequestMapping("/controller")
public class ControlController {

    /** The latest snapshot and the recent decisions, oldest first. */
    public record ControllerView(Controller.Snapshot latest, List<Controller.Decision> decisions) {}

    private final Controller controller;

    public ControlController(Controller controller) {
        this.controller = controller;
    }

    @GetMapping
    public ControllerView view() {
        return new ControllerView(controller.latest(), controller.decisions());
    }
}
