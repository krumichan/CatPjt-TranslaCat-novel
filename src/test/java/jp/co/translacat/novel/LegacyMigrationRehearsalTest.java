package jp.co.translacat.novel;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import jp.co.translacat.novel.infrastructure.persistence.LegacyArchiveImporter;
import org.junit.jupiter.api.Test;
import org.springframework.core.io.ClassPathResource;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.jdbc.datasource.init.ResourceDatabasePopulator;

import java.util.UUID;

import static org.assertj.core.api.Assertions.*;

class LegacyMigrationRehearsalTest {
    // 레거시 내보내기를 격리 H2에 재적용해 출처와 값이 유지되며 수정된 행과 깨진 참조를 거부하는지 확인한다.
    @Test
    void repeatedAdditiveImportPreservesAllValuesProvenanceRelationsAndRollsBackConflict() throws Exception {
        // 준비: 운영 DB를 읽지 않고 합성 legacy export를 독립 H2에 사용한다.
        ObjectMapper json = new ObjectMapper();
        var datasource =
                new DriverManagerDataSource("jdbc:h2:mem:" + UUID.randomUUID() + ";DB_CLOSE_DELAY=-1", "sa", "");
        var jdbc = new JdbcTemplate(datasource);
        new ResourceDatabasePopulator(new ClassPathResource("schema.sql")).execute(datasource);
        LegacyArchiveImporter importer =
                new LegacyArchiveImporter(jdbc, json, new DataSourceTransactionManager(datasource));
        var export = json.readTree(new ClassPathResource("fixtures/legacy-preservation.json").getInputStream());

        // 먼저 같은 파일을 두 번 반영하고 스키마를 다시 적용해 행과 내보내기 지문의 재사용 여부를 확인한다.
        var first = importer.importDocument(export);
        var repeated = importer.importDocument(export);
        new ResourceDatabasePopulator(new ClassPathResource("schema.sql")).execute(datasource);

        // 검증: 수량·관계·hash와 과거 Gemini provenance는 사실 그대로다.
        assertThat(first.rowCount()).isEqualTo(6);
        assertThat(first.relationCount()).isEqualTo(4);
        assertThat(first.insertedRows()).isEqualTo(6);
        assertThat(repeated.insertedRows()).isZero();
        assertThat(repeated.reusedRows()).isEqualTo(6);
        assertThat(repeated.rowHashes()).isEqualTo(first.rowHashes());
        assertThat(repeated.manifestSha256()).isEqualTo(first.manifestSha256());
        String archived = jdbc.queryForObject(
                "SELECT row_json FROM novel_legacy_record WHERE table_name='episodeContents'", String.class);
        assertThat(json.readTree(archived)).isEqualTo(export.path("tables").path("episodeContents").get(0));
        assertThat(json.readTree(archived).path("provider").asText()).isEqualTo("gemini");
        assertThat(jdbc.queryForObject("SELECT COUNT(*) FROM novel_source_current", Integer.class)).isZero();

        // 처음 반영한 원래 JSON을 보관해 두고 같은 식별자의 변경값이 기존 행을 덮어쓰는지 비교한다.
        var conflicting = export.deepCopy();
        ((ObjectNode) conflicting.path("tables").path("episodeContents").get(0)).put("ko", "Changed value");
        assertThatThrownBy(() -> importer.importDocument(conflicting)).hasMessage("LEGACY_ROW_CONFLICT");
        assertThat(jdbc.queryForObject("SELECT COUNT(*) FROM novel_legacy_record", Integer.class)).isEqualTo(6);
        assertThat(jdbc.queryForObject(
                           "SELECT row_json FROM novel_legacy_record WHERE table_name='episodeContents'", String.class))
                .isEqualTo(archived);

        // 검증: 깨진 관계도 보관을 시작하기 전에 실패한다.
        var broken = export.deepCopy();
        ((ObjectNode) broken.path("tables").path("episodes").get(0)).put("novelId", 999);
        assertThatThrownBy(() -> importer.importDocument(broken)).hasMessage("LEGACY_RELATION_MISSING");
    }
}
