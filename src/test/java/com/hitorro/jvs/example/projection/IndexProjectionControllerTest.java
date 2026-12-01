package com.hitorro.jvs.example.projection;

import com.hitorro.index.config.LuceneFieldTypes;
import com.hitorro.util.json.JsonMappers;
import com.hitorro.util.json.keys.propaccess.Propaccess;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MockMvc;

import java.io.InputStream;

import static org.hamcrest.Matchers.*;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.*;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.*;

/**
 * The engine admin switch and the Project page's API: both engines produce index instructions for
 * a demo document, and flipping the switch changes the plan the shared "lucene" cache serves.
 * Uses this checkout's config/types (surefire sets HT_BIN) and the shipped lucene_fields.json.
 */
@SpringBootTest
@AutoConfigureMockMvc
@DisplayName("Index projection and engine switch API")
class IndexProjectionControllerTest {

    private static final String DOC = """
            {"type":"demo_document","id":{"domain":"legal","did":"doc-001"},
             "title":{"mls":[{"lang":"en","text":"Merger Agreement Between Acme and GlobalTech"}]},
             "body":{"mls":[{"lang":"en","text":"Acme Corporation, headquartered in San Francisco, agreed to merge."}]},
             "author":"Sarah Mitchell","department":"Legal","keywords":["merger","corporate"],
             "classification":"confidential","file_size":2450000}""";

    @Autowired
    private MockMvc mockMvc;

    @Autowired
    private EngineSettings engines;

    @BeforeAll
    static void loadLuceneFieldTypes() throws Exception {
        try (InputStream in = IndexProjectionControllerTest.class.getResourceAsStream("/projection/lucene_fields.json")) {
            LuceneFieldTypes.getInstance().loadFrom(JsonMappers.json().readTree(in));
        }
    }

    @AfterEach
    void restoreDefaults() {
        engines.set("LEGACY", "LEGACY");
    }

    private static String body(String engine, String path) {
        return "{\"doc\":" + DOC + ",\"engine\":\"" + engine + "\",\"pathStrategy\":\"" + path + "\",\"repeat\":3}";
    }

    @Test
    @DisplayName("GET /api/admin/engines reports the defaults")
    void defaults() throws Exception {
        mockMvc.perform(get("/api/admin/engines"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.projectionEngine").value("LEGACY"))
                .andExpect(jsonPath("$.pathStrategy").value(Propaccess.getStrategy().name()));
    }

    @Test
    @DisplayName("PUT /api/admin/engines switches both engines; bad values are refused")
    void setEngines() throws Exception {
        mockMvc.perform(put("/api/admin/engines").contentType(MediaType.APPLICATION_JSON)
                        .content("{\"projectionEngine\":\"plan\",\"pathStrategy\":\"NEW\"}"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.projectionEngine").value("PLAN"))
                .andExpect(jsonPath("$.pathStrategy").value("NEW"));
        mockMvc.perform(get("/api/admin/engines"))
                .andExpect(jsonPath("$.projectionEngine").value("PLAN"))
                .andExpect(jsonPath("$.pathStrategy").value("NEW"));
        mockMvc.perform(put("/api/admin/engines").contentType(MediaType.APPLICATION_JSON)
                        .content("{\"projectionEngine\":\"FAST\"}"))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.error").value(containsString("LEGACY or PLAN")));
    }

    @Test
    @DisplayName("Side by side: legacy and PLAN give the same index instructions, each from its own plan")
    void compareBothEngines() throws Exception {
        mockMvc.perform(post("/api/jvs/project").contentType(MediaType.APPLICATION_JSON).content(body("BOTH", "NEW")))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.legacy.projectionEngine").value("LEGACY"))
                .andExpect(jsonPath("$.plan.projectionEngine").value("PLAN"))
                .andExpect(jsonPath("$.legacy.pathStrategy").value("NEW"))
                .andExpect(jsonPath("$.legacy.fieldCount").value(greaterThan(0)))
                .andExpect(jsonPath("$.legacy.planActions.LuceneIndexerAction").exists())
                .andExpect(jsonPath("$.plan.planActions.PlanLuceneIndexerAction").exists())
                .andExpect(jsonPath("$.legacy.fields[?(@.name == 'author.identifier_s' && @.luceneField == 'StringField')].value").value(hasItem("Sarah Mitchell")))
                .andExpect(jsonPath("$.diff.identicalFields").value(true))
                .andExpect(jsonPath("$.legacy.timing.repeat").value(3));
        // The run put the JVM-wide settings back.
        mockMvc.perform(get("/api/admin/engines"))
                .andExpect(jsonPath("$.projectionEngine").value("LEGACY"))
                .andExpect(jsonPath("$.pathStrategy").value("LEGACY"));
    }

    @Test
    @DisplayName("Toggling the switch changes the engine a CURRENT projection uses")
    void toggleChangesEngine() throws Exception {
        mockMvc.perform(post("/api/jvs/project").contentType(MediaType.APPLICATION_JSON).content(body("CURRENT", "CURRENT")))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.projectionEngine").value("LEGACY"))
                .andExpect(jsonPath("$.planActions.LuceneIndexerAction").exists())
                .andExpect(jsonPath("$.planActions.PlanLuceneIndexerAction").doesNotExist());

        engines.set("PLAN", "NEW");
        mockMvc.perform(post("/api/jvs/project").contentType(MediaType.APPLICATION_JSON).content(body("CURRENT", "CURRENT")))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.projectionEngine").value("PLAN"))
                .andExpect(jsonPath("$.pathStrategy").value("NEW"))
                .andExpect(jsonPath("$.planActions.PlanLuceneIndexerAction").exists())
                .andExpect(jsonPath("$.planActions.LuceneIndexerAction").doesNotExist());

        engines.set("LEGACY", null);
        mockMvc.perform(post("/api/jvs/project").contentType(MediaType.APPLICATION_JSON).content(body("CURRENT", "CURRENT")))
                .andExpect(jsonPath("$.projectionEngine").value("LEGACY"))
                .andExpect(jsonPath("$.planActions.LuceneIndexerAction").exists());
    }

    @Test
    @DisplayName("Analyzer column: language analyzer for text, NER analyzer for textmarkup, keyword for identifiers")
    void analyzerNames() {
        org.assertj.core.api.Assertions.assertThat(IndexProjectionService.analyzerFor("title.mls.segmented.text_en_m", "text", "en"))
                .isEqualTo("EnglishAnalyzer");
        org.assertj.core.api.Assertions.assertThat(IndexProjectionService.analyzerFor("body.mls.segmented_ner.textmarkup_de_m", "textmarkup", "de"))
                .isEqualTo("NERMarkupLanguageAnalyzer(de)");
        org.assertj.core.api.Assertions.assertThat(IndexProjectionService.analyzerFor("author.identifier_s", "identifier", null))
                .isEqualTo("KeywordAnalyzer");
        org.assertj.core.api.Assertions.assertThat(IndexProjectionService.methodOf("title.mls.segmented_normhash.long_m")).isEqualTo("long");
    }

    @Test
    @DisplayName("Samples list the demo documents; a document without a known type is a 400")
    void samplesAndErrors() throws Exception {
        mockMvc.perform(get("/api/jvs/project/samples"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.length()").value(greaterThan(0)))
                .andExpect(jsonPath("$[0].doc.type").exists());
        mockMvc.perform(post("/api/jvs/project").contentType(MediaType.APPLICATION_JSON)
                        .content("{\"doc\":{\"title\":\"x\"},\"engine\":\"LEGACY\"}"))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.error").value(containsString("no known type")));
    }
}
