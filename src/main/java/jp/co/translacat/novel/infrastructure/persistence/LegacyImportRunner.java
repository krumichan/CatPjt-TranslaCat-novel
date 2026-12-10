package jp.co.translacat.novel.infrastructure.persistence;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.ApplicationArguments;
import org.springframework.boot.ApplicationRunner;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Component;

import java.nio.file.Files;
import java.nio.file.Path;

@Component
@ConditionalOnProperty(name = "novel.legacy.import-file")
public class LegacyImportRunner implements ApplicationRunner {
    private final LegacyArchiveImporter importer;
    private final ObjectMapper json;
    private final String file;
    private final String report;

    public LegacyImportRunner(LegacyArchiveImporter importer, ObjectMapper json,
            @Value("${novel.legacy.import-file}") String file, @Value("${novel.legacy.report-file}") String report,
            @Value("${spring.datasource.url}") String database,
            @Value("${spring.main.web-application-type:servlet}") String webType) {
        if (!database.startsWith("jdbc:h2:") || !"none".equals(webType)) {
            throw new IllegalArgumentException("LEGACY_REHEARSAL_REQUIRES_LOCAL_H2_OFFLINE");
        }
        this.importer = importer;
        this.json = json;
        this.file = file;
        this.report = report;
    }

    /** H2 오프라인 리허설에서 지정한 파일을 읽어 아카이브에 반영하고 지정 경로에 영수증을 쓴다. */
    @Override
    public void run(ApplicationArguments args) throws Exception {
        // 제한된 로컬 export 파일만 읽으며 DSN/운영 연결/자동 export 경로는 제공하지 않는다.
        Path input = Path.of(file).toAbsolutePath().normalize();
        if (!Files.isRegularFile(input) || Files.size(input) > 50_000_000) {
            throw new IllegalArgumentException("LEGACY_EXPORT_FILE_INVALID");
        }

        // 입력 파일의 범위와 크기를 먼저 확인한 뒤 반영한다. 반영이 성공해야 그 결과를 파일에 쓸 수 있다.
        var receipt = importer.importDocument(json.readTree(input.toFile()));
        json.writerWithDefaultPrettyPrinter().writeValue(Path.of(report).toFile(), receipt);
    }
}
