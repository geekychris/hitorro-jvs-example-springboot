package com.hitorro.jvs.example.projection;

import com.hitorro.index.config.FieldPatternAnalyzerWrapper;
import com.hitorro.index.config.LuceneAnalyzerRegistry;
import com.hitorro.index.indexer.LuceneExecutionBuilderMapper;
import com.hitorro.index.indexer.LuceneProjectionContext;
import com.hitorro.jsontypesystem.JVS;
import com.hitorro.jsontypesystem.Type;
import com.hitorro.jsontypesystem.executors.ExecutionBuilder;
import com.hitorro.jsontypesystem.executors.ExecutionNode;
import com.hitorro.jsontypesystem.executors.ExecutorAction;
import com.hitorro.jvs.example.NdjsonPipelineService;
import com.hitorro.jvs.example.projection.EngineSettings.ProjectionEngineChoice;
import com.hitorro.util.core.events.cache.HashCache;
import com.hitorro.util.core.iterator.JSONIterator;
import com.hitorro.util.json.JsonValues;
import com.hitorro.util.json.keys.propaccess.Propaccess;
import org.apache.lucene.document.Document;
import org.apache.lucene.index.DocValuesType;
import org.apache.lucene.index.IndexOptions;
import org.apache.lucene.index.IndexableField;
import org.apache.lucene.util.BytesRef;
import org.springframework.stereotype.Service;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.node.ObjectNode;

import java.io.Reader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.stream.Stream;

/**
 * Projects one document to the Lucene fields the index writer would add for it, under a chosen
 * projection engine (legacy or PLAN) and path engine, and compares the two projection engines.
 *
 * <p>It uses the same plan cache as {@code JVSLuceneIndexWriter}
 * ({@code Type.getExecBuilderCache("lucene", LuceneExecutionBuilderMapper.me)}) and the same
 * {@link LuceneProjectionContext}, and fills in {@code id.id} the way the writer does before
 * projecting. It leaves out the two fields the writer adds after the projection: {@code _source}
 * (the document JSON) and {@code _uid}.</p>
 */
@Service
public class IndexProjectionService {

    private static final int MAX_REPEAT = 10_000;
    private static final int MAX_VALUE_CHARS = 2_000;

    private final EngineSettings engines;
    private final NdjsonPipelineService datasets;

    public IndexProjectionService(EngineSettings engines, NdjsonPipelineService datasets) {
        this.engines = engines;
        this.datasets = datasets;
    }

    // ─── Samples ─────────────────────────────────────────────────

    /** The demo documents shipped in data/*.ndjson, for the page's picker. */
    public List<Map<String, Object>> samples() throws Exception {
        List<Map<String, Object>> out = new ArrayList<>();
        Path dir = datasets.getDatasetPath().toAbsolutePath().getParent();
        if (dir == null || !Files.isDirectory(dir)) return out;
        List<Path> files;
        try (Stream<Path> s = Files.list(dir)) {
            files = s.filter(p -> p.getFileName().toString().startsWith("demo-documents")
                            && p.getFileName().toString().endsWith(".ndjson"))
                    .sorted().toList();
        }
        for (Path f : files) {
            String file = f.getFileName().toString();
            int i = 0;
            try (Reader r = Files.newBufferedReader(f, StandardCharsets.UTF_8);
                 JSONIterator it = new JSONIterator(r)) {
                while (it.hasNext()) {
                    JsonNode doc = it.next();
                    Map<String, Object> m = new LinkedHashMap<>();
                    m.put("id", file + "#" + i);
                    m.put("file", file);
                    m.put("type", text(doc.path("type")));
                    m.put("did", text(doc.path("id").path("did")));
                    m.put("title", firstMlsText(doc.path("title")));
                    m.put("doc", doc);
                    out.add(m);
                    i++;
                }
            }
        }
        return out;
    }

    // ─── Projection ──────────────────────────────────────────────

    /**
     * Projects {@code doc} under the given engines ({@code null} = the current setting) and
     * restores the JVM-wide settings afterwards.
     */
    public Map<String, Object> project(JsonNode doc, String typeOverride, ProjectionEngineChoice projection,
                                       Propaccess.Strategy path, int repeat) {
        ObjectNode src = prepare(doc, typeOverride);
        Type type = typeOf(src);
        int n = Math.max(1, Math.min(repeat, MAX_REPEAT));
        return engines.withEngines(projection, path, () -> run(src, type, n));
    }

    /** Projects under legacy and under PLAN (same path engine) and lines the fields up. */
    public Map<String, Object> compare(JsonNode doc, String typeOverride, Propaccess.Strategy path, int repeat) {
        Map<String, Object> legacy = project(doc, typeOverride, ProjectionEngineChoice.LEGACY, path, repeat);
        Map<String, Object> plan = project(doc, typeOverride, ProjectionEngineChoice.PLAN, path, repeat);
        Map<String, Object> out = new LinkedHashMap<>();
        out.put("legacy", legacy);
        out.put("plan", plan);
        out.put("diff", diff(rows(legacy), rows(plan)));
        return out;
    }

    private static ObjectNode prepare(JsonNode doc, String typeOverride) {
        if (doc == null || !doc.isObject()) {
            throw new IllegalArgumentException("document must be a JSON object");
        }
        ObjectNode src = (ObjectNode) doc.deepCopy();
        if (typeOverride != null && !typeOverride.isBlank()) {
            src.put("type", typeOverride.trim());
        }
        return src;
    }

    private static Type typeOf(ObjectNode src) {
        Type type = new JVS(src.deepCopy()).getType();
        if (type == null) {
            throw new IllegalArgumentException("the document has no known type: set \"type\" in it or choose one ("
                    + text(src.path("type")) + " was not found)");
        }
        return type;
    }

    private Map<String, Object> run(ObjectNode src, Type type, int repeat) {
        HashCache<Type, ExecutionBuilder> cache = Type.getExecBuilderCache("lucene", LuceneExecutionBuilderMapper.me);
        long t0 = System.nanoTime();
        ExecutionBuilder builder = cache.get(type);
        long planNanos = System.nanoTime() - t0;
        if (builder == null) {
            throw new IllegalStateException("no Lucene plan for type " + type.getName());
        }
        ExecutionNode root = builder.getExecutor();

        Document first = null;
        long total = 0, min = Long.MAX_VALUE, firstNanos = 0;
        for (int i = 0; i < repeat; i++) {
            JVS jvs = new JVS(src.deepCopy());
            ensureIdField(jvs);
            long s = System.nanoTime();
            LuceneProjectionContext ctx = new LuceneProjectionContext(jvs);
            try {
                root.project(ctx);
            } catch (Exception e) {
                throw new IllegalStateException("projection failed: " + e.getMessage(), e);
            }
            long d = System.nanoTime() - s;
            if (i == 0) {
                first = ctx.getDocument();
                firstNanos = d;
            }
            total += d;
            min = Math.min(min, d);
        }

        Map<String, Object> timing = new LinkedHashMap<>();
        timing.put("planLookupMs", ms(planNanos));
        timing.put("firstMs", ms(firstNanos));
        timing.put("avgMs", ms(total / repeat));
        timing.put("minMs", ms(min));
        timing.put("repeat", repeat);

        List<Map<String, Object>> rows = describe(first);
        Map<String, Object> out = new LinkedHashMap<>();
        out.put("projectionEngine", engines.projectionEngine().name());
        out.put("pathStrategy", engines.pathStrategy().name());
        out.put("type", type.getName());
        out.put("planActions", actionCounts(root));
        out.put("fieldCount", rows.size());
        out.put("timing", timing);
        out.put("fields", rows);
        return out;
    }

    // ─── Describing the Lucene document ──────────────────────────

    static List<Map<String, Object>> describe(Document doc) {
        List<Map<String, Object>> rows = new ArrayList<>();
        int pos = 0;
        for (IndexableField f : doc.getFields()) {
            Map<String, Object> r = new LinkedHashMap<>();
            String name = f.name();
            boolean indexed = f.fieldType().indexOptions() != IndexOptions.NONE;
            boolean tokenized = indexed && f.fieldType().tokenized();
            String method = methodOf(name);
            String lang = FieldPatternAnalyzerWrapper.extractLanguageFromFieldName(name);
            r.put("pos", pos++);
            r.put("name", name);
            r.put("value", valueOf(f));
            r.put("luceneField", f.getClass().getSimpleName());
            r.put("method", method);
            r.put("lang", lang);
            r.put("stored", f.fieldType().stored());
            r.put("indexed", indexed);
            r.put("tokenized", tokenized);
            DocValuesType dv = f.fieldType().docValuesType();
            r.put("docValues", dv == DocValuesType.NONE ? null : dv.name());
            r.put("analyzer", tokenized ? analyzerFor(name, method, lang) : null);
            rows.add(r);
        }
        return rows;
    }

    /** The hitorro index method encoded in the field name's last segment, e.g. text_en_s gives text. */
    static String methodOf(String name) {
        String last = name.substring(name.lastIndexOf('.') + 1);
        int us = last.indexOf('_');
        return us > 0 ? last.substring(0, us) : last;
    }

    /** The analyzer the index applies to a tokenized field (as FieldPatternAnalyzerWrapper picks it). */
    static String analyzerFor(String name, String method, String lang) {
        String type = FieldPatternAnalyzerWrapper.extractAnalyzerTypeFromFieldName(name);
        if ("text".equals(type)) {
            return LuceneAnalyzerRegistry.getLanguageAnalyzer(lang).getClass().getSimpleName();
        }
        if ("textmarkup".equals(type)) {
            return "NERMarkupLanguageAnalyzer(" + lang + ")";
        }
        if (type != null) {
            return LuceneAnalyzerRegistry.getTypeAnalyzer("identifier").getClass().getSimpleName();
        }
        return "index default (" + method + ")";
    }

    private static String valueOf(IndexableField f) {
        String v = f.stringValue();
        if (v == null && f.numericValue() != null) v = f.numericValue().toString();
        if (v == null) {
            BytesRef b = f.binaryValue();
            if (b != null) v = b.utf8ToString();
        }
        if (v != null && v.length() > MAX_VALUE_CHARS) {
            v = v.substring(0, MAX_VALUE_CHARS) + "… (" + v.length() + " chars)";
        }
        return v;
    }

    private static Map<String, Integer> actionCounts(ExecutionNode root) {
        Map<String, Integer> counts = new TreeMap<>();
        countActions(root, counts, 0);
        return counts;
    }

    private static void countActions(ExecutionNode node, Map<String, Integer> counts, int depth) {
        if (node == null || depth > 64) return;
        ExecutorAction[] actions = node.getActions();
        if (actions != null) {
            for (ExecutorAction a : actions) {
                if (a != null) counts.merge(a.getClass().getSimpleName(), 1, Integer::sum);
            }
        }
        // ExecutionRow is package-private in jsontypesystem; reach its child node reflectively.
        Object[] rows = node.getRows();
        if (rows != null) {
            for (Object row : rows) {
                if (row != null) countActions(childOf(row), counts, depth + 1);
            }
        }
    }

    private static ExecutionNode childOf(Object row) {
        try {
            java.lang.reflect.Method m = row.getClass().getDeclaredMethod("getExecNode");
            m.setAccessible(true);
            return (ExecutionNode) m.invoke(row);
        } catch (ReflectiveOperationException | RuntimeException e) {
            return null;
        }
    }

    // ─── Diff ────────────────────────────────────────────────────

    @SuppressWarnings("unchecked")
    private static List<Map<String, Object>> rows(Map<String, Object> result) {
        return (List<Map<String, Object>>) result.get("fields");
    }

    private static String key(Map<String, Object> r) {
        return r.get("name") + "\u0000" + r.get("luceneField") + "\u0000" + r.get("value");
    }

    /**
     * Lines up two field lists by (name, Lucene field class, value), counting duplicates, and
     * reports which side each field appears on and whether the order differs.
     */
    static Map<String, Object> diff(List<Map<String, Object>> legacy, List<Map<String, Object>> plan) {
        Map<String, Map<String, Object>> merged = new LinkedHashMap<>();
        Map<String, Integer> occurrence = new HashMap<>();
        List<String> legacyOrder = new ArrayList<>();
        for (Map<String, Object> r : legacy) {
            String k = key(r) + "\u0000" + occurrence.merge(key(r), 1, Integer::sum);
            legacyOrder.add(k);
            Map<String, Object> m = new LinkedHashMap<>(r);
            m.remove("pos");
            m.put("legacyPos", r.get("pos"));
            m.put("planPos", null);
            merged.put(k, m);
        }
        occurrence.clear();
        List<String> planOrder = new ArrayList<>();
        for (Map<String, Object> r : plan) {
            String k = key(r) + "\u0000" + occurrence.merge(key(r), 1, Integer::sum);
            planOrder.add(k);
            Map<String, Object> m = merged.get(k);
            if (m == null) {
                m = new LinkedHashMap<>(r);
                m.remove("pos");
                m.put("legacyPos", null);
                merged.put(k, m);
            }
            m.put("planPos", r.get("pos"));
        }
        int onlyLegacy = 0, onlyPlan = 0, both = 0;
        List<Map<String, Object>> rows = new ArrayList<>();
        for (Map<String, Object> m : merged.values()) {
            String status = m.get("legacyPos") == null ? "plan-only" : m.get("planPos") == null ? "legacy-only" : "both";
            m.put("status", status);
            switch (status) {
                case "plan-only" -> onlyPlan++;
                case "legacy-only" -> onlyLegacy++;
                default -> both++;
            }
            rows.add(m);
        }
        Map<String, Object> out = new LinkedHashMap<>();
        out.put("identicalFields", onlyLegacy == 0 && onlyPlan == 0);
        out.put("sameOrder", legacyOrder.equals(planOrder));
        out.put("both", both);
        out.put("legacyOnly", onlyLegacy);
        out.put("planOnly", onlyPlan);
        out.put("rows", rows);
        return out;
    }

    // ─── Helpers ─────────────────────────────────────────────────

    /** As JVSLuceneIndexWriter.ensureIdField: id.id = domain:did when it is missing. */
    private static void ensureIdField(JVS jvs) {
        JsonNode root = jvs.getJsonNode();
        JsonNode id = root.path("id");
        if (!id.isObject()) return;
        String existing = text(id.path("id"));
        if (existing != null && !existing.isEmpty()) return;
        String domain = text(id.path("domain"));
        String did = text(id.path("did"));
        if (domain != null && !domain.isEmpty() && did != null && !did.isEmpty()) {
            ((ObjectNode) id).put("id", domain + ":" + did);
        }
    }

    private static String text(JsonNode n) {
        return n != null && n.isString() ? JsonValues.textValue(n) : null;
    }

    private static String firstMlsText(JsonNode field) {
        JsonNode mls = field.path("mls");
        if (mls.isArray() && !mls.isEmpty()) {
            String t = text(mls.get(0).path("text"));
            if (t != null) return t.length() > 90 ? t.substring(0, 90) + "…" : t;
        }
        return null;
    }

    private static double ms(long nanos) {
        return Math.round(nanos / 1_000.0) / 1_000.0;
    }
}
