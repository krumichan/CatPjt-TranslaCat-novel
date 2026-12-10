package jp.co.translacat.novel;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.sun.net.httpserver.HttpServer;
import jp.co.translacat.novel.domain.EpisodeKey;
import jp.co.translacat.novel.domain.NovelProblem;
import jp.co.translacat.novel.domain.SentenceSegmenter;
import jp.co.translacat.novel.domain.SourceEpisode;
import jp.co.translacat.novel.infrastructure.ai.OpenAiExecutionAdapter;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.*;

class AiTransportContractTest {
    private final ObjectMapper json = new ObjectMapper();
    private HttpServer server;
    private OpenAiExecutionAdapter adapter;
    private List<SourceEpisode.Segment> segments;
    private final AtomicInteger requests = new AtomicInteger();
    private volatile int status = 200;
    private volatile String response;
    private volatile String body;
    private volatile long bodyDelayMillis;
    private volatile String traceHeader;
    private volatile String requestedPath;

    // 각 테스트에 임시 loopback 응답기와 변환 어댑터를 제공한다. 실제 공급자에 접속하지 않는다.
    @BeforeEach
    void setup() throws Exception {
        // 준비: 유료 provider가 아닌 loopback HTTP 계약 fixture.
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/internal/v1/model/execute", exchange -> {
            // 응답을 쓰기 전에 호출 횟수·경로·헤더·본문을 기록해 전송 계약을 검증할 수 있게 한다.
            requests.incrementAndGet();
            traceHeader = exchange.getRequestHeaders().getFirst("X-Novel-Trace-Id");
            requestedPath = exchange.getRequestURI().getPath();
            body = new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8);
            byte[] bytes = response.getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().set("Content-Type", "application/json");
            exchange.sendResponseHeaders(status, bytes.length);

            // 헤더를 전송한 다음에만 본문을 늦춰 연결 성공과 전체 요청 시간 제한을 따로 재현한다.
            if (bodyDelayMillis > 0) {
                try {
                    Thread.sleep(bodyDelayMillis);
                } catch (InterruptedException ignored) {
                }
            }
            exchange.getResponseBody().write(bytes);
            exchange.close();
        });

        // 임시 포트가 정해진 뒤 해당 주소를 어댑터에 전달한다.
        server.start();
        adapter = new OpenAiExecutionAdapter(json, "http://127.0.0.1:" + server.getAddress().getPort(), "test-only-key",
                "expected-model", "expected-speech", "LUNA", true);
        segments = new SentenceSegmenter()
                           .segment(new EpisodeKey("syosyetu", "n123aa", "1"), "題", List.of("猫。犬。"), null, null)
                           .segments();
    }

    // 테스트가 끝나면 지연된 응답까지 포함해 임시 HTTP 서버를 닫는다.
    @AfterEach
    void stop() {
        server.stop(0);
    }

    // 루비 읽기가 요청에 포함되고, 문자나 숫자가 없는 응답은 성공 결과로 반환되지 않는지 확인한다.
    @Test
    void optInRubyReachesHttpAndPlaceholderCannotReturnAsValidatedTranslation() throws Exception {
        var source = new SentenceSegmenter().segment(new EpisodeKey("syosyetu", "n123aa", "1"), "題",
                List.of("遥は来た。"), null, null, List.of(List.of(new SourceEpisode.RubyToken(0, 1, "遥", "はるか"))));
        response = json.writeValueAsString(Map.of("provider", "openai", "model", "expected-model", "providerCalls", 1,
                "inputTokens", 1, "outputTokens", 1, "output", Map.of("s0", "」")));

        // 전송 성공 여부와 내용 검증을 분리하기 위해 루비를 포함한 입력에 형식상 유효한 자리표시자 응답을 돌려준다.
        assertThatThrownBy(
                ()
                        -> adapter.translate("c1111111-1111-4111-8111-111111111111", "guard:0:0", source.segments(),
                                List.of(), Map.of(), 3000,
                                jp.co.translacat.novel.domain.TranslationOptions.ResponseShape.KEYED_V4,
                                jp.co.translacat.novel.domain.TranslationOptions.ValidationPolicy
                                        .MINIMUM_LETTER_DIGIT_V2,
                                jp.co.translacat.novel.domain.TranslationOptions.AnnotationPolicy.SOURCE_RUBY_V1))
                .hasMessage("TRANSLATION_MINIMUM_CONTENT_INVALID");

        // 응답이 거절된 후에도 실제 HTTP 본문에서 루비의 읽기와 요구 키를 확인한다.
        var request = json.readTree(body);
        var data = json.readTree(request.path("messages").get(0).path("content").asText());
        assertThat(data.at("/items/0/rubyTokens/0/reading").asText()).isEqualTo("はるか");
        assertThat(request.path("responseSchema").path("required")).isEqualTo(json.valueToTree(List.of("s0")));
        assertThat(requests.get()).isEqualTo(1);
    }

    // 일반 모델 요청의 엄격 스키마, 호출 한도, 남은 기한과 원문 식별자 복원을 HTTP 경계에서 확인한다.
    @Test
    void strictGenericRequestCarriesOneCallDeadlineAndSourceAsData() throws Exception {
        response = json.writeValueAsString(Map.of("provider", "openai", "model", "expected-model", "providerCalls", 1,
                "inputTokens", 10, "outputTokens", 20, "output",
                Map.of("items", List.of(Map.of("id", "s1", "text", "개"), Map.of("id", "s0", "text", "고양이")))));

        // 실행
        var translated = adapter.translate("trace-1", segments, List.of("隣の文。"), 3210);

        // 검증
        var sent = json.readTree(body);
        assertThat(sent.path("maxProviderCalls").asInt()).isEqualTo(1);
        assertThat(sent.path("remainingMilliseconds").asInt()).isEqualTo(3210);
        assertThat(sent.path("strict").asBoolean()).isTrue();
        assertThat(sent.path("reasoningEffort").asText()).isEqualTo("none");
        assertThat(sent.has("tools")).isFalse();
        var input = json.readTree(sent.path("messages").get(0).path("content").asText());
        assertThat(input.path("items").get(0).path("id").asText()).isEqualTo("s0");
        assertThat(input.path("items").get(1).path("id").asText()).isEqualTo("s1");
        assertThat(sent.path("responseSchema")
                           .path("properties")
                           .path("items")
                           .path("items")
                           .path("properties")
                           .path("id")
                           .path("enum"))
                .isEqualTo(json.valueToTree(List.of("s0", "s1")));
        assertThat(translated.items())
                .containsExactlyInAnyOrderEntriesOf(
                        Map.of(segments.getFirst().id(), "고양이", segments.getLast().id(), "개"));
        assertThat(requests.get()).isEqualTo(1);
    }

    // 재시도 가능한 일반 오류는 대기 시간을 밀리초로 전달하고 상위 응답의 상세 문구를 노출하지 않는지 확인한다.
    @Test
    void retryAfterSecondsSurvivesGenericErrorContractWithoutLeakingMessage() {
        // 준비
        status = 503;
        response =
                "{\"detail\":{\"code\":\"PROVIDER_UNAVAILABLE\",\"retryable\":true,\"retryAfterSeconds\":2,\"message\":\"sensitive\"}}";

        // 실행 및 검증
        assertThatThrownBy(() -> adapter.translate("retry", segments, List.of(), 1000))
                .isInstanceOfSatisfying(NovelProblem.class, problem -> {
                    // 시간 단위가 변환됐는지와 공개 메시지에 공급자 상세가 남지 않는지를 함께 검증한다.
                    assertThat(problem.retryAfterMillis()).isEqualTo(2000);
                    assertThat(problem.retryable()).isTrue();
                    assertThat(problem.getMessage()).isEqualTo("PROVIDER_UNAVAILABLE");
                });
        assertThat(requests.get()).isEqualTo(1);
    }

    // 공급자 식별 오류와 모델 거부가 성공하지 않고, 거부 응답의 재시도 표시도 무시하는지 확인한다.
    @Test
    void providerMismatchAndRefusalCannotBecomeSuccessfulOrRetryable() throws Exception {
        // 준비 및 실행: 공급자 identity 위조를 거부한다.
        response = json.writeValueAsString(Map.of("provider", "gemini", "model", "expected-model", "providerCalls", 1,
                "inputTokens", 1, "outputTokens", 1, "output", Map.of("items", List.of())));
        assertThatThrownBy(() -> adapter.translate("mismatch", segments, List.of(), 1000))
                .hasMessage("AI_PROVIDER_IDENTITY_MISMATCH");

        // 실행 및 검증: retryable=true인 잘못된 upstream refusal도 우회하지 않는다.
        status = 503;
        response = "{\"detail\":{\"code\":\"PROVIDER_REFUSAL\",\"retryable\":true}}";
        assertThatThrownBy(() -> adapter.translate("refused", segments, List.of(), 1000))
                .isInstanceOfSatisfying(NovelProblem.class, problem -> assertThat(problem.retryable()).isFalse());
    }

    // 헤더가 제때 도착해도 본문이 지연되면 전체 요청 기한 안에 타임아웃을 반환하는지 확인한다.
    @Test
    void stalledResponseBodyCannotOutliveTheWholeRequestDeadline() {
        // 준비: headers는 즉시 오지만 본문은 deadline 이후에 도착한다.
        response = "{}";
        bodyDelayMillis = 1200;
        long started = System.nanoTime();

        // 실행 및 검증
        assertThatThrownBy(() -> adapter.translate("body-timeout", segments, List.of(), 150))
                .hasMessage("PROVIDER_TIMEOUT");
        assertThat(java.util.concurrent.TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - started)).isLessThan(800);
    }

    // 작품 용어집을 구조화된 데이터로 전송하고 원격 평문 HTTP 주소를 어댑터가 거부하는지 확인한다.
    @Test
    void workGlossaryIsStructuredDataAndPlainRemoteHttpIsRejected() throws Exception {
        // 준비
        response = json.writeValueAsString(Map.of("provider", "openai", "model", "expected-model", "providerCalls", 1,
                "inputTokens", 10, "outputTokens", 20, "output",
                Map.of("items", List.of(Map.of("id", "s0", "text", "고양이"), Map.of("id", "s1", "text", "개")))));

        // 실행
        adapter.translate("with-glossary", segments, List.of(), Map.of("猫", "고양이"), 1000);

        // 검증
        var message = json.readTree(body).path("messages").get(0).path("content").asText();
        assertThat(json.readTree(message).path("glossary").path("猫").asText()).isEqualTo("고양이");
        assertThatThrownBy(()
                                   -> new OpenAiExecutionAdapter(
                                           json, "http://ai.remote.invalid", "key", "model", "speech", "LUNA", true))
                .hasMessage("NOVEL_AI_URL_INVALID");
    }

    // 격리 프로필 요청의 추적 헤더와 본문 ID를 분리하고, 응답 프로필 버전이 바뀌면 호출을 거부하는지 확인한다.
    @Test
    void isolatedProfileCannotSilentlyChangeIdentityAndRootTraceIsNotTheCallId() throws Exception {
        adapter.configureProfile(new jp.co.translacat.novel.infrastructure.ai.NovelAiProfile(
                "verified-profile", "v1", "low", "default", 32768));
        Map<String, Object> result = new java.util.HashMap<>();
        result.put("provider", "openai");
        result.put("model", "expected-model");
        result.put("providerCalls", 1);
        result.put("profileId", "verified-profile");
        result.put("profileVersion", "v1");
        result.put("reasoningEffort", "low");
        result.put("serviceTier", "default");
        result.put("inputTokens", 100);
        result.put("outputTokens", 50);
        result.put("cachedInputTokens", 20);
        result.put("reasoningTokens", 10);
        result.put("metadata",
                Map.of("queueMs", 3.0, "providerMs", 20.0, "providerRequestId", "req_safe", "secret", "must-not-copy"));
        result.put("output",
                Map.of("items", List.of(Map.of("id", "s0", "text", "고양이"), Map.of("id", "s1", "text", "개"))));
        response = json.writeValueAsString(result);

        // 먼저 정상 응답을 주어 프로필 경로, 두 종류의 추적 ID, 공개 가능한 시간 계측 필드를 확인한다.
        String trace = "aaaaaaaa-aaaa-4aaa-aaaa-aaaaaaaaaaaa";
        var translated = adapter.translate(trace, "job:0:1", segments, List.of(), Map.of(), 3000);
        var request = json.readTree(body);
        assertThat(requestedPath).isEqualTo("/internal/v1/model/execute-profile");
        assertThat(traceHeader).isEqualTo(trace);
        assertThat(request.path("traceId").asText()).isEqualTo("job:0:1");
        assertThat(request.has("model") || request.has("tier") || request.has("reasoningEffort")).isFalse();
        assertThat(request.path("maxOutputTokens").asInt()).isEqualTo(32768);
        assertThat(translated.timings())
                .containsEntry("aiQueueMs", 3.0)
                .containsEntry("providerMs", 20.0)
                .containsEntry("providerTtftMs", null)
                .doesNotContainKey("secret");

        // 다른 응답 값은 유지한 채 버전만 바꿔 식별자 불일치 자체가 실패 원인임을 분리한다.
        result.put("profileVersion", "changed-v2");
        response = json.writeValueAsString(result);
        assertThatThrownBy(() -> adapter.translate(trace, "job:1:1", segments, List.of(), Map.of(), 3000))
                .hasMessage("AI_PROFILE_IDENTITY_MISMATCH");
        assertThat(requests.get()).isEqualTo(2);
    }

    // 키 기반 응답이 원래 세그먼트를 복원하고 같은 JSON 키가 반복되면 덮어쓰지 않고 오류를 반환하는지 확인한다.
    @Test
    void keyedResponseUsesRequiredPropertiesAndDuplicateJsonKeysCannotOverwriteTranslation() throws Exception {
        response =
                "{\"provider\":\"openai\",\"model\":\"expected-model\",\"providerCalls\":1,\"inputTokens\":10,\"outputTokens\":20,"
                + "\"output\":{\"s1\":\"개\",\"s0\":\"고양이\"}}";

        // 정상 응답에서 공급자의 짧은 필드 이름과 결과의 원래 세그먼트 ID를 각각 검증한다.
        var result = adapter.translate("c1111111-1111-4111-8111-111111111111", "keyed:0:0", segments, List.of(),
                Map.of(), 3000, jp.co.translacat.novel.domain.TranslationOptions.ResponseShape.KEYED_V3);
        assertThat(json.readTree(body).path("schemaName").asText()).isEqualTo("novel_segments_keyed_v3");
        assertThat(json.readTree(body).path("responseSchema").path("required"))
                .isEqualTo(json.valueToTree(List.of("s0", "s1")));
        assertThat(result.items().keySet())
                .containsExactlyElementsOf(segments.stream().map(SourceEpisode.Segment::id).toList());

        // 같은 응답에 중복 키만 만들어 마지막 값이 첫 번역 값을 덮는지 구분한다.
        response = response.replace("\"s0\":\"고양이\"", "\"s0\":\"고양이\",\"s0\":\"덮어쓰기\"");
        assertThatThrownBy(()
                                   -> adapter.translate("c1111111-1111-4111-8111-111111111111", "keyed:0:1", segments,
                                           List.of(), Map.of(), 3000,
                                           jp.co.translacat.novel.domain.TranslationOptions.ResponseShape.KEYED_V3))
                .hasMessage("AI_RESPONSE_INVALID");
    }
}
