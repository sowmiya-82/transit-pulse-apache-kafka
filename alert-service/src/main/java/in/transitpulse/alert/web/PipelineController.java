package in.transitpulse.alert.web;

import in.transitpulse.alert.application.PipelineInspector;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

/** Live topic and partition state, for the pipeline diagram on the dashboard. */
@RestController
@RequestMapping("/api/pipeline")
public class PipelineController {

    private final PipelineInspector inspector;

    public PipelineController(PipelineInspector inspector) {
        this.inspector = inspector;
    }

    @GetMapping
    public PipelineInspector.PipelineView pipeline() {
        return inspector.describe();
    }
}
