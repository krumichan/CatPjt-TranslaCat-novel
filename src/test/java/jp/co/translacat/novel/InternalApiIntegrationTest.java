package jp.co.translacat.novel;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.jsonwebtoken.Jwts;
import io.jsonwebtoken.security.Keys;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.web.servlet.MockMvc;

import java.time.Instant;
import java.util.Base64;
import java.util.Date;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.*;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.*;

@SpringBootTest(properties = {
        "spring.datasource.url=jdbc:h2:mem:novel-api-test;DB_CLOSE_DELAY=-1",
        "novel.internal.secret-base64=MDEyMzQ1Njc4OWFiY2RlZjAxMjM0NTY3ODlhYmNkZWY=",
        "novel.ai.enabled=false"
})
@ActiveProfiles("local-validation")
@AutoConfigureMockMvc
class InternalApiIntegrationTest {
    private static final String BASE = "/internal/v1/novel/syosyetu/n123aa/episodes/1";
    private static final byte[] KEY = Base64.getDecoder().decode("MDEyMzQ1Njc4OWFiY2RlZjAxMjM0NTY3ODlhYmNkZWY=");
    @Autowired MockMvc mvc;
    @Autowired ObjectMapper json;

    // 소설 읽기와 음성 요청이 내부 자격을 강제하고, 유효한 비관리자와 잘못된 자격에 서로 다른 상태를 반환하는지 확인한다.
    @Test
    void missingInvalidAudienceExpiredAndNonAdminAreDeniedBeforeSourceOrAudio() throws Exception {
        // 준비/실행/검증: 모든 공개할 내부 suffix가 같은 서명/actor 정책을 거친다.
        mvc.perform(get(BASE + "/reader")).andExpect(status().isUnauthorized());
        mvc.perform(get(BASE + "/reader").header("Authorization", "Bearer forged")).andExpect(status().isUnauthorized());
        mvc.perform(get(BASE + "/reader").header("Authorization", token("USER", "translacat-novel", 60)))
                .andExpect(status().isForbidden()).andExpect(jsonPath("$.code").value("NOVEL_ADMIN_REQUIRED"));

        // 읽기는 다른 수신자의 토큰을, 음성 생성은 이미 만료한 토큰을 각각 외부 작업 전에 거부해야 한다.
        mvc.perform(get(BASE + "/reader").header("Authorization", token("ADMIN", "translacat-ll", 60)))
                .andExpect(status().isUnauthorized());
        mvc.perform(post(BASE + "/audio").header("Authorization", token("ADMIN", "translacat-novel", -10))
                .contentType("application/json").content("{}"))
                .andExpect(status().isUnauthorized());
        mvc.perform(get(BASE + "/reader").header("Authorization", token("ADMIN", "translacat-novel", 301)))
                .andExpect(status().isUnauthorized());
    }

    // 통과한 추적 ID의 반송, 잘못된 추적 ID 거절과 원문 길이의 코드 포인트 기준 집계를 확인한다.
    @Test
    void traceIsValidatedEchoedAndSourceVolumeDoesNotCountChunksOrUtf16Units() throws Exception {
        String auth = token("ADMIN", "translacat-novel", 60);
        String path = "/internal/v1/novel/syosyetu/n2604qf/episodes/16";
        String trace = "a1111111-1111-4111-8111-111111111111";

        // 보조 평면 문자와 공백만 있는 문단을 먼저 저장해 집계에서 UTF-16 길이와 원문 분량을 구분한다.
        mvc.perform(post(path + "/fixture").header("Authorization", auth).contentType("application/json")
                .content(json.writeValueAsString(Map.of("title", "題", "paragraphs", List.of("猫😀。", "　 \t\u00a0\ufeff", "犬。")))))
                .andExpect(status().isOk());

        // 저장본을 조회해 공급자나 원문 재수신 없이 추적 ID와 코드 포인트 통계가 반환되는지 확인한다.
        mvc.perform(get(path + "/reader").header("Authorization", auth).header("X-Novel-Trace-Id", trace))
                .andExpect(status().isOk()).andExpect(header().string("X-Novel-Trace-Id", trace))
                .andExpect(jsonPath("$.traceId").value(trace)).andExpect(jsonPath("$.progress.sourceCodePoints").value(5))
                .andExpect(jsonPath("$.progress.completedSourceCodePoints").value(0))
                .andExpect(jsonPath("$.timings.authMs").isNumber()).andExpect(jsonPath("$.timings.sourceFetchIncluded").value(false))
                .andExpect(jsonPath("$.timings.providerTtftMs").doesNotExist());

        // 동일한 인증과 경로에 잘못된 추적 ID만 보내 400이 추적 검증에서 발생하는지 확인한다.
        mvc.perform(get(path + "/reader").header("Authorization", auth).header("X-Novel-Trace-Id", "bad-header"))
                .andExpect(status().isBadRequest()).andExpect(jsonPath("$.code").value("TRACE_ID_INVALID"));
    }

    // 조회에선 작업을 만들지 않고, 시작 요청에서는 비활성 AI 오류를 실제 실패 상태로 저장하는지 확인한다.
    @Test
    void authenticatedReadIsFreeAndExplicitStartPersistsFailureWithoutFabricatingTranslation() throws Exception {
        // 준비: 검증 profile의 격리 H2에 자체 원문만 넣는다.
        String auth = token("ADMIN", "translacat-novel", 60);
        String source = mvc.perform(post(BASE + "/fixture").header("Authorization", auth).contentType("application/json")
                        .content(json.writeValueAsString(Map.of("title", "題", "paragraphs", List.of("猫がいた。", "")))))
                .andExpect(status().isOk()).andReturn().getResponse().getContentAsString();
        String revision = json.readTree(source).path("revision").asText();

        // 실행: GET은 실행 요청을 생성하지 않는다.
        mvc.perform(get(BASE + "/reader").header("Authorization", auth))
                .andExpect(status().isOk()).andExpect(jsonPath("$.state").value("SOURCE_READY"))
                .andExpect(jsonPath("$.jobId").doesNotExist()).andExpect(jsonPath("$.segments[0].ko").doesNotExist());

        // 원문 버전이 확인된 명시적 POST에서만 작업을 생성하고 저장한 작업 상태를 나중에 조회한다.
        String started = mvc.perform(post(BASE + "/translations").header("Authorization", auth).contentType("application/json")
                        .content(json.writeValueAsString(Map.of("revision", revision, "idempotencyKey", "api-start"))))
                .andExpect(status().isOk()).andReturn().getResponse().getContentAsString();
        String id = json.readTree(started).path("jobId").asText();

        // 검증: disabled AI는 명시 실패이고 일본어 복사/빈 성공으로 저장되지 않는다.
        String result = "";
        for (int i = 0; i < 100; i++) {
            result = mvc.perform(get(BASE + "/translations/" + id).header("Authorization", auth))
                    .andExpect(status().isOk()).andReturn().getResponse().getContentAsString();
            if (!json.readTree(result).path("state").asText().equals("RUNNING")) {
                break;
            }
            Thread.sleep(10);
        }
        assertThat(json.readTree(result).path("state").asText()).isEqualTo("FAILED");
        assertThat(json.readTree(result).path("segments").get(0).path("errorCode").asText()).isEqualTo("AI_EXECUTION_NOT_CONFIGURED");
        assertThat(json.readTree(result).path("durableComplete").asBoolean()).isFalse();
        mvc.perform(post(BASE + "/translations").header("Authorization", auth).contentType("application/json")
                        .content("{\"revision\":\"old\",\"idempotencyKey\":\"bad\"}"))
                .andExpect(status().isConflict()).andExpect(jsonPath("$.code").value("SOURCE_REVISION_CHANGED"));
    }

    // 테스트용 서명 키로 권한, 수신자와 만료 시간이 다른 Bearer 값을 만든다.
    private String token(String role, String audience, int expiry) {
        Instant now = Instant.now();
        return "Bearer " + Jwts.builder().issuer("translacat-be").audience().add(audience).and().subject("1")
                .claim("service", "translacat-be").claim("tokenUse", "novel-internal").claim("roles", List.of(role))
                .issuedAt(Date.from(now)).expiration(Date.from(now.plusSeconds(expiry)))
                .signWith(Keys.hmacShaKeyFor(KEY), Jwts.SIG.HS256).compact();
    }
}
