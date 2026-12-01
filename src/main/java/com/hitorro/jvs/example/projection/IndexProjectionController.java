package com.hitorro.jvs.example.projection;

import com.hitorro.jvs.example.projection.EngineSettings.ProjectionEngineChoice;
import com.hitorro.util.json.JsonValues;
import com.hitorro.util.json.keys.propaccess.Propaccess;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;
import tools.jackson.databind.JsonNode;

import java.util.List;
import java.util.Map;

/**
 * The Project page's API and the engine admin switch.
 *
 * <pre>
 *   GET  /api/admin/engines              current projection engine and path strategy
 *   PUT  /api/admin/engines              {"projectionEngine":"PLAN","pathStrategy":"NEW"} (either may be left out)
 *   GET  /api/jvs/project/samples        demo documents to pick from
 *   POST /api/jvs/project                {"doc":{...}, "type":"demo_document", "engine":"LEGACY|PLAN|CURRENT|BOTH",
 *                                         "pathStrategy":"LEGACY|OPTIMIZED|NEW|CURRENT", "repeat":20}
 * </pre>
 */
@RestController
@CrossOrigin(origins = "*")
public class IndexProjectionController {

    private final EngineSettings engines;
    private final IndexProjectionService projections;

    public IndexProjectionController(EngineSettings engines, IndexProjectionService projections) {
        this.engines = engines;
        this.projections = projections;
    }

    @GetMapping("/api/admin/engines")
    public Map<String, Object> getEngines() {
        return engines.describe();
    }

    @RequestMapping(value = "/api/admin/engines", method = {RequestMethod.PUT, RequestMethod.POST})
    public ResponseEntity<Map<String, Object>> setEngines(@RequestBody JsonNode body) {
        try {
            return ResponseEntity.ok(engines.set(str(body, "projectionEngine"), str(body, "pathStrategy")));
        } catch (IllegalArgumentException e) {
            return ResponseEntity.badRequest().body(Map.of("error", e.getMessage()));
        }
    }

    @GetMapping("/api/jvs/project/samples")
    public ResponseEntity<List<Map<String, Object>>> samples() throws Exception {
        return ResponseEntity.ok(projections.samples());
    }

    @PostMapping("/api/jvs/project")
    public ResponseEntity<Map<String, Object>> project(@RequestBody JsonNode body) {
        try {
            JsonNode doc = body.get("doc");
            String type = str(body, "type");
            String engine = str(body, "engine");
            Propaccess.Strategy path = EngineSettings.parsePath(str(body, "pathStrategy"));
            int repeat = body.has("repeat") ? JsonValues.asInt(body.get("repeat")) : 1;
            if (engine != null && engine.equalsIgnoreCase("BOTH")) {
                return ResponseEntity.ok(projections.compare(doc, type, path, repeat));
            }
            ProjectionEngineChoice pe = EngineSettings.parseProjection(engine);
            return ResponseEntity.ok(projections.project(doc, type, pe, path, repeat));
        } catch (IllegalArgumentException e) {
            return ResponseEntity.badRequest().body(Map.of("error", e.getMessage()));
        } catch (IllegalStateException e) {
            return ResponseEntity.unprocessableEntity().body(Map.of("error", e.getMessage()));
        }
    }

    private static String str(JsonNode body, String field) {
        JsonNode n = body == null ? null : body.get(field);
        return n == null || n.isNull() ? null : JsonValues.asText(n);
    }
}
