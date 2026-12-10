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

    /**
     * 하나의 반출 패키지를 원래 식별자·값·관계를 보존하는 아카이브에 보태고 삽입·재사용 영수증을 반환한다.
     * 식별자나 참조 오류는 422, 같은 원본 키의 내용 충돌은 409로 처리한다. 트랜잭션 안의 변경은 실패 시 함께 되돌린다.
     */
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
        // 쓰기 전에 모든 테이블의 식별자를 모으고 정렬한 행 지문을 계산해 같은 값을 다시 반출해도 비교할 수 있게 한다.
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

        // 관계 검증부터 행 보관과 영수증 등록까지 한 트랜잭션에서 처리한다.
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

            // 모든 관계가 유효한 뒤 원본 키와 해시를 비교한다. 같은 내용은 재사용하고 다른 내용은 삽입하지 않는다.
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

            // 행 처리가 끝난 뒤 동일 패키지 재실행을 구분할 매니페스트를 기록한다.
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

    // 원본의 문자열·정수 식별자를 비교할 문자열로 바꾼다. 허용 형식이 없으면 422로 처리한다.
    private String identity(JsonNode value) {
        if ((!value.isTextual() && !value.isIntegralNumber()) || !value.asText().matches("[A-Za-z0-9._:-]{1,100}")) {
            throw new NovelProblem("LEGACY_ID_INVALID", 422);
        }
        return value.asText();
    }

    // 해시 입력을 위해 객체 키만 정렬한다. 배열의 순서와 각 값의 자료형은 원래대로 유지한다.
    private JsonNode canonical(JsonNode value) {
        if (value.isObject()) {
            ObjectNode result = json.createObjectNode();
            List<String> keys = new ArrayList<>();
            value.fieldNames().forEachRemaining(keys::add);
            keys.stream().sorted().forEach(key -> result.set(key, canonical(value.get(key))));
            return result;
        }

        // 배열은 원래 순서로 순회하고 안에 있는 객체에만 동일한 정렬 규칙을 적용한다.
        if (value.isArray()) {
            ArrayNode result = json.createArrayNode();
            value.forEach(item -> result.add(canonical(item)));
            return result;
        }
        return value;
    }

    // 검증된 매니페스트 또는 행을 JSON으로 직렬화한다. 실패 세부 내용은 반환하지 않는다.
    private String encode(Object value) {
        try {
            return json.writeValueAsString(value);
        } catch (Exception exception) {
            throw new NovelProblem("LEGACY_EXPORT_INVALID", 422);
        }
    }
}
