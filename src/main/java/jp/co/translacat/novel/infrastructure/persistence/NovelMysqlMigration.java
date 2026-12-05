package jp.co.translacat.novel.infrastructure.persistence;

import org.springframework.boot.ApplicationArguments;
import org.springframework.boot.ApplicationRunner;
import org.springframework.context.annotation.Profile;
import org.springframework.core.io.ClassPathResource;
import org.springframework.stereotype.Component;
import javax.sql.DataSource;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.HexFormat;
import java.util.List;

/** 명시적 MySQL profile에서만 사용하는 보존형 additive migration. 운영 접속은 배포자가 설정한다. */
@Component
@Profile("novel-mysql")
public final class NovelMysqlMigration implements ApplicationRunner {
    private final DataSource dataSource;
    public NovelMysqlMigration(DataSource dataSource) {
        this.dataSource = dataSource;
    }
    @Override
    public void run(ApplicationArguments arguments) throws Exception {
        try (var connection = dataSource.getConnection(); var statement = connection.createStatement()) {
            // 같은 catalog를 사용하는 여러 인스턴스의 DDL 실행을 직렬화한다.
            String database = connection.getCatalog();
            if (database == null || !database.matches("[A-Za-z0-9_]{1,40}"))
                throw new IllegalStateException("NOVEL_DATABASE_NAME_INVALID");
            String lock = "novel_migration_" + database;
            try (var query = connection.prepareStatement("SELECT GET_LOCK(?,30)")) {
                query.setString(1, lock);
                try (var result = query.executeQuery()) {
                    if (!result.next() || result.getInt(1) != 1)
                        throw new IllegalStateException("NOVEL_MIGRATION_LOCK_TIMEOUT");
                }
            }
            try {
                statement.execute(
                        "CREATE TABLE IF NOT EXISTS novel_schema_history(version VARCHAR(100) PRIMARY KEY,checksum CHAR(64) NOT NULL,applied_at BIGINT NOT NULL)");
                for (String name : List.of("V001__novel_core.sql", "V002__novel_recovery.sql",
                             "V003__novel_catalog.sql", "V004__novel_repair_diagnostics.sql")) {
                    byte[] bytes = new ClassPathResource("db/mysql/" + name).getInputStream().readAllBytes();
                    String hash = HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(bytes));
                    try (var query = connection.prepareStatement(
                                 "SELECT checksum FROM novel_schema_history WHERE version=?")) {
                        query.setString(1, name);
                        try (var result = query.executeQuery()) {
                            if (result.next()) {
                                if (!hash.equals(result.getString(1)))
                                    throw new IllegalStateException("NOVEL_MIGRATION_CHECKSUM_MISMATCH");
                                continue;
                            }
                        }
                    }
                    // MySQL DDL은 암묵 commit이다. 각 문장은 재실행 가능한 CREATE IF NOT EXISTS만 사용한다.
                    String sql = new String(bytes, StandardCharsets.UTF_8).replaceAll("(?m)^\\s*--[^\\r\\n]*", "");
                    for (String part : sql.split(";"))
                        if (!part.isBlank())
                            statement.execute(part);
                    try (var insert = connection.prepareStatement(
                                 "INSERT INTO novel_schema_history(version,checksum,applied_at) VALUES(?,?,?)")) {
                        insert.setString(1, name);
                        insert.setString(2, hash);
                        insert.setLong(3, System.currentTimeMillis());
                        insert.executeUpdate();
                    }
                }
            } finally {
                try (var release = connection.prepareStatement("SELECT RELEASE_LOCK(?)")) {
                    release.setString(1, lock);
                    release.execute();
                }
            }
        }
    }
}
