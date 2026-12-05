package com.hitorro.jvs.example;

import com.hitorro.kvstore.Result;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

import java.nio.file.Files;
import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.*;

class DocumentStoreServiceTest {

    private static final JsonMapper MAPPER = JsonMapper.builder().build();

    @TempDir
    Path tmp;

    @Test
    void putAndGetRoundTripByDomainAndDid() throws Exception {
        DocumentStoreService svc = new DocumentStoreService(tmp.resolve("kv").toString());
        try {
            assertTrue(svc.isOpen());
            JsonNode doc = MAPPER.readTree("{\"id\":{\"domain\":\"d1\",\"did\":\"x9\"},\"title\":\"hello\"}");
            assertEquals("d1/x9", svc.buildKey(doc));
            assertTrue(svc.put("d1/x9", doc).isSuccess());
            Result<JsonNode> got = svc.get("d1/x9");
            assertTrue(got.isSuccess());
            assertEquals("hello", got.getOrThrow().get("title").asText());
            assertNull(svc.buildKey(MAPPER.readTree("{\"title\":\"no id\"}")));
        } finally {
            svc.cleanup();
        }
    }

    @Test
    void missingKeyIsNotFound() {
        DocumentStoreService svc = new DocumentStoreService(tmp.resolve("kv2").toString());
        try {
            Result<JsonNode> r = svc.get("nope/none");
            assertTrue(r.isFailure() || r.getValue().isEmpty());
        } finally {
            svc.cleanup();
        }
    }

    @Test
    void unusablePathLeavesStoreClosedAndPutFails() throws Exception {
        Path file = Files.writeString(tmp.resolve("afile"), "x");
        DocumentStoreService svc = new DocumentStoreService(file.resolve("sub").toString());
        assertFalse(svc.isOpen());
        assertFalse(svc.put("a/b", MAPPER.readTree("{}")).isSuccess());
        assertFalse(svc.get("a/b").isSuccess());
    }
}
