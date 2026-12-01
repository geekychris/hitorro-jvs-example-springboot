package com.hitorro.jvs.example.projection;

import com.hitorro.jsontypesystem.projections.plan.ProjectionEngine;
import com.hitorro.util.json.keys.propaccess.Propaccess;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Supplier;

/**
 * The two engine switches HiTorro has, read and changed while the app runs.
 *
 * <ul>
 *   <li><b>Projection engine</b> (hitorro-jsontypesystem, HITORRO-4): {@code LEGACY} or {@code PLAN},
 *       held in the {@code hitorro.projection.engine} system property, which the library reads on
 *       every projection. Plan caches keep one plan per engine (jsontypesystem 4.1.1), so a switch
 *       applies to types already indexed too.</li>
 *   <li><b>Path engine</b> (hitorro-core's Propaccess, HITORRO-2): {@code LEGACY}, {@code OPTIMIZED}
 *       (both the old engine) or {@code NEW}, changed with {@code Propaccess.setStrategy}
 *       (hitorro-core 4.1.1).</li>
 * </ul>
 *
 * <p>Both are JVM-wide. {@link #withEngines} switches them for one piece of work (the Project
 * page's legacy-vs-PLAN comparison) and puts them back; it and {@link #set} hold one lock, so two
 * comparisons don't interleave. Other work running at the same moment (indexing, search) sees the
 * temporary setting.</p>
 */
@Service
public class EngineSettings {

    private static final Logger log = LoggerFactory.getLogger(EngineSettings.class);

    public enum ProjectionEngineChoice { LEGACY, PLAN }

    private final ReentrantLock lock = new ReentrantLock();

    public ProjectionEngineChoice projectionEngine() {
        return ProjectionEngine.isPlanEngine() ? ProjectionEngineChoice.PLAN : ProjectionEngineChoice.LEGACY;
    }

    public Propaccess.Strategy pathStrategy() {
        return Propaccess.getStrategy();
    }

    public Map<String, Object> describe() {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("projectionEngine", projectionEngine().name());
        m.put("pathStrategy", pathStrategy().name());
        m.put("projectionEngineOptions", new String[]{"LEGACY", "PLAN"});
        m.put("pathStrategyOptions", new String[]{"LEGACY", "OPTIMIZED", "NEW"});
        m.put("projectionEngineProperty", ProjectionEngine.PROPERTY);
        m.put("pathStrategyProperty", "hitorro.propaccess.strategy");
        return m;
    }

    /** Sets either or both switches (null leaves one as it is). */
    public Map<String, Object> set(String projectionEngine, String pathStrategy) {
        ProjectionEngineChoice pe = parseProjection(projectionEngine);
        Propaccess.Strategy ps = parsePath(pathStrategy);
        lock.lock();
        try {
            if (pe != null) {
                applyProjection(pe);
                log.info("Projection engine set to {}", pe);
            }
            if (ps != null) {
                Propaccess.setStrategy(ps);
                log.info("Propaccess path strategy set to {}", ps);
            }
        } finally {
            lock.unlock();
        }
        return describe();
    }

    /**
     * Runs {@code work} with the given engines (null = leave as is) and restores the previous
     * settings afterwards.
     */
    public <T> T withEngines(ProjectionEngineChoice projection, Propaccess.Strategy path, Supplier<T> work) {
        lock.lock();
        ProjectionEngineChoice savedProjection = projectionEngine();
        Propaccess.Strategy savedPath = pathStrategy();
        try {
            if (projection != null) applyProjection(projection);
            if (path != null) Propaccess.setStrategy(path);
            return work.get();
        } finally {
            applyProjection(savedProjection);
            Propaccess.setStrategy(savedPath);
            lock.unlock();
        }
    }

    private static void applyProjection(ProjectionEngineChoice pe) {
        if (pe == ProjectionEngineChoice.PLAN) {
            System.setProperty(ProjectionEngine.PROPERTY, ProjectionEngine.PLAN_VALUE);
        } else {
            System.clearProperty(ProjectionEngine.PROPERTY);
        }
    }

    /** {@code null}, blank or {@code CURRENT} mean "leave as is". */
    public static ProjectionEngineChoice parseProjection(String s) {
        if (s == null || s.isBlank() || s.equalsIgnoreCase("CURRENT")) return null;
        try {
            return ProjectionEngineChoice.valueOf(s.trim().toUpperCase(Locale.ROOT));
        } catch (IllegalArgumentException e) {
            throw new IllegalArgumentException("projection engine must be LEGACY or PLAN, not '" + s + "'");
        }
    }

    /** {@code null}, blank or {@code CURRENT} mean "leave as is". */
    public static Propaccess.Strategy parsePath(String s) {
        if (s == null || s.isBlank() || s.equalsIgnoreCase("CURRENT")) return null;
        try {
            return Propaccess.Strategy.valueOf(s.trim().toUpperCase(Locale.ROOT));
        } catch (IllegalArgumentException e) {
            throw new IllegalArgumentException("path strategy must be LEGACY, OPTIMIZED or NEW, not '" + s + "'");
        }
    }
}
