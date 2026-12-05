package jp.co.translacat.novel.infrastructure.persistence;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import jp.co.translacat.novel.domain.NovelProblem;
import jp.co.translacat.novel.domain.SentenceSegmenter;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;

/** 기존 provider/ruby/번역/사용자 참조를 원래 JSON 값 그대로 보존하는 additive archive. */
@Component
public class LegacyArchiveImporter {
    private static final List<String> TABLES =
            List.of("platforms", "novels", "episodes", "episodeContents", "dictionaries", "recentViews");
    private static final Map<String, Map<String, String>> RELATIONS = Map.of("novels",
            Map.of("platformId", "platforms"), "episodes", Map.of("novelId", "novels"), "episodeContents",
            Map.of("episodeId", "episodes"), "recentViews", Map.of("platformId", "platforms"));
    private final JdbcTemplate jdbc;
    private final ObjectMapper json;
    private final TransactionTemplate transaction;

    public LegacyArchiveImporter(JdbcTemplate jdbc, ObjectMapper json, PlatformTransactionManager manager) {
        this.jdbc = jdbc;
        this.json = json;
        this.transaction = new TransactionTemplate(manager);
    }

    public record Receipt(String sourceInstanceId, String manifestSha256, int rowCount, int relationCount,
            int insertedRows, int reusedRows, Map<String, Integer> tableCounts, Map<String, String> rowHashes) {}
    private record Row(String table, String id, String canonical, String hash, JsonNode node) {}

    public Receipt importDocument(JsonNode document) {
        // 완전한 export package 구조와 행 identity부터 검사한다. 기존 DB를 직접 읽지 않는다.
        if (document == null || !document.isObject()
                || !"novel-legacy-export-v1".equals(document.path("schemaVersion").asText())
                || !document.path("sourceInstanceId").isTextual()
                || !document.path("sourceInstanceId").asText().matches("[A-Za-z0-9._:-]{1,100}")
                || !document.path("tables").isObject() || document.path("tables").size() != TABLES.size()) {
            throw new NovelProblem("LEGACY_EXPORT_INVALID", 422);
        }
        String instance = document.path("sourceInstanceId").asText();
        List<Row> rows = new ArrayList<>();
        Map<String, Set<String>> ids = new HashMap<>();
        Map<String, Integer> counts = new TreeMap<>();
        Map<String, String> hashes = new TreeMap<>();
        for (String table : TABLES) {
            JsonNode values = document.path("tables").path(table);
            if (!values.isArray()) {
                throw new NovelProblem("LEGACY_EXPORT_INVALID", 422);
            }
            ids.put(table, new HashSet<>());
            counts.put(table, values.size());
            for (JsonNode value : values) {
                String id = identity(value.path("id"));
                if (!value.isObject() || !ids.get(table).add(id)) {
                    throw new NovelProblem("LEGACY_DUPLICATE_ID", 422);
                }
                String canonical = encode(canonical(value));
                if (canonical.length() > 500_000 || rows.size() >= 100_000) {
                    throw new NovelProblem("LEGACY_EXPORT_TOO_LARGE", 413);
                }
                String hash = SentenceSegmenter.hash(canonical);
                rows.add(new Row(table, id, canonical, hash, value));
                hashes.put(table + ":" + id, hash);
            }
        }
        String manifest = SentenceSegmenter.hash(encode(hashes));

        return transaction.execute(status -> {
            // 같은 원본 identity의 내용이 바뀌면 전체 import를 rollback하고 비교를 요구한다.
            int relationCount = 0;
            for (Row row : rows) {
                for (var reference : RELATIONS.getOrDefault(row.table(), Map.of()).entrySet()) {
                    String parentId = identity(row.node().path(reference.getKey()));
                    if (!ids.get(reference.getValue()).contains(parentId)) {
                        throw new NovelProblem("LEGACY_RELATION_MISSING", 422);
                    }
                    relationCount++;
                }
            }
            int inserted = 0;
            for (Row row : rows) {
                List<String> existing = jdbc.queryForList("SELECT row_sha256 FROM novel_legacy_record "
                                + "WHERE source_instance_id=? AND table_name=? AND legacy_id=?",
                        String.class, instance, row.table(), row.id());
                if (!existing.isEmpty()) {
                    if (!existing.getFirst().equals(row.hash())) {
                        throw new NovelProblem("LEGACY_ROW_CONFLICT", 409);
                    }
                    continue;
                }
                jdbc.update(
                        "INSERT INTO novel_legacy_record(source_instance_id,table_name,legacy_id,row_sha256,row_json,imported_at) "
                                + "VALUES(?,?,?,?,?,?)",
                        instance, row.table(), row.id(), row.hash(), row.canonical(), System.currentTimeMillis());
                inserted++;
            }
            try {
                jdbc.update(
                        "INSERT INTO novel_legacy_import(source_instance_id,manifest_sha256,row_count,relation_count,imported_at) "
                                + "VALUES(?,?,?,?,?)",
                        instance, manifest, rows.size(), relationCount, System.currentTimeMillis());
            } catch (DuplicateKeyException ignored) {
                // 같은 manifest의 재실행은 archive 데이터를 수정하지 않는다.
            }
            return new Receipt(instance, manifest, rows.size(), relationCount, inserted, rows.size() - inserted,
                    Map.copyOf(counts), Map.copyOf(hashes));
        });
    }

    private String identity(JsonNode value) {
        if ((!value.isTextual() && !value.isIntegralNumber()) || !value.asText().matches("[A-Za-z0-9._:-]{1,100}")) {
            throw new NovelProblem("LEGACY_ID_INVALID", 422);
        }
        return value.asText();
    }

    private JsonNode canonical(JsonNode value) {
        if (value.isObject()) {
            ObjectNode result = json.createObjectNode();
            List<String> keys = new ArrayList<>();
            value.fieldNames().forEachRemaining(keys::add);
            keys.stream().sorted().forEach(key -> result.set(key, canonical(value.get(key))));
            return result;
        }
        if (value.isArray()) {
            ArrayNode result = json.createArrayNode();
            value.forEach(item -> result.add(canonical(item)));
            return result;
        }
        return value;
    }

    private String encode(Object value) {
        try {
            return json.writeValueAsString(value);
        } catch (Exception exception) {
            throw new NovelProblem("LEGACY_EXPORT_INVALID", 422);
        }
    }
}
