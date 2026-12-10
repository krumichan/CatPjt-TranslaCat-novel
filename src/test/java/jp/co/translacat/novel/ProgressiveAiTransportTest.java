package jp.co.translacat.novel;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.sun.net.httpserver.HttpServer;
import jp.co.translacat.novel.domain.*;
import jp.co.translacat.novel.infrastructure.ai.NovelAiProfile;
import jp.co.translacat.novel.infrastructure.ai.OpenAiExecutionAdapter;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.*;

class ProgressiveAiTransportTest {
    private HttpServer server;
    private final ObjectMapper json = new ObjectMapper();
    private final List<SourceEpisode.Segment> items =
            new SentenceSegmenter()
                    .segment(new EpisodeKey("syosyetu", "n123aa", "1"), "題", List.of("猫。犬。"), null, null)
                    .segments();

    @AfterEach
    void stop() {
        if (server != null)
            server.stop(0);
    }

    // 최종 결과를 보류한 동안 먼저 검증한 문장이 콜백으로 전달되고, 최종 반환 시 그 값이 정확히 일치하는지 확인한다.
    @Test
    void completedSentenceArrivesBeforeProviderResultAndMatchesFinal() throws Exception {
        CountDownLatch firstReceived = new CountDownLatch(1);
        CountDownLatch releaseFinal = new CountDownLatch(1);
        // 첫 이벤트를 먼저 내보내고 콜백을 관측할 때까지 마지막 결과를 차단한다.
        start(exchange -> {
            exchange.getRequestBody().readAllBytes();
            exchange.getResponseHeaders().set("Content-Type", "text/event-stream");
            exchange.sendResponseHeaders(200, 0);
            var output = exchange.getResponseBody();
            output.write(field("s0", "고양이").getBytes(StandardCharsets.UTF_8));
            output.flush();
            if (!releaseFinal.await(2, TimeUnit.SECONDS))
                throw new AssertionError("field callback blocked");
            output.write(field("s1", "개").getBytes(StandardCharsets.UTF_8));
            output.write(result(Map.of("s0", "고양이", "s1", "개")).getBytes(StandardCharsets.UTF_8));
            output.close();
        });
        var published = new ArrayList<String>();
        var pool = Executors.newSingleThreadExecutor();
        try {
            var running = pool.submit(()
                                              -> adapter().translateProgressive(null, "call:0:0", items, List.of(),
                                                      Map.of(), 10_000, TranslationOptions.ResponseShape.KEYED_V4,
                                                      TranslationOptions.ValidationPolicy.MINIMUM_LETTER_DIGIT_V2,
                                                      TranslationOptions.AnnotationPolicy.NONE, (segment, text) -> {
                                                          published.add(text);
                                                          if (published.size() == 1)
                                                              firstReceived.countDown();
                                                      }));

            // 최종 응답을 막아 둔 상태에서 첫 문장만 전달됐는지 검사해야 스트림 진행 전달을 독립적으로 확인할 수 있다.
            assertThat(firstReceived.await(2, TimeUnit.SECONDS)).isTrue();
            assertThat(published).containsExactly("고양이");
            assertThat(running.isDone()).isFalse();
            releaseFinal.countDown();
            assertThat(running.get(3, TimeUnit.SECONDS).items())
                    .containsExactlyInAnyOrderEntriesOf(Map.of(items.get(0).id(), "고양이", items.get(1).id(), "개"));
        } finally {
            releaseFinal.countDown();
            pool.shutdownNow();
        }
    }

    // 진행 문장을 전달했더라도 마지막 전체 응답이 다른 값을 보내면 검증 완료 번역을 반환하지 않는지 확인한다.
    @Test
    void lateFinalMismatchNeverReturnsVerifiedTranslation() throws Exception {
        // 진행 이벤트의 두 값은 정상으로 두고 마지막 전체 결과에서 첫 값만 바꾼다.
        start(exchange -> {
            exchange.getRequestBody().readAllBytes();
            exchange.getResponseHeaders().set("Content-Type", "text/event-stream");
            exchange.sendResponseHeaders(200, 0);
            var output = exchange.getResponseBody();
            output.write(field("s0", "고양이").getBytes(StandardCharsets.UTF_8));
            output.write(field("s1", "개").getBytes(StandardCharsets.UTF_8));
            output.write(result(Map.of("s0", "바뀐 고양이", "s1", "개")).getBytes(StandardCharsets.UTF_8));
            output.close();
        });
        var published = new ArrayList<String>();
        assertThatThrownBy(
                ()
                        -> adapter().translateProgressive(null, "call:0:0", items, List.of(), Map.of(), 10_000,
                                TranslationOptions.ResponseShape.KEYED_V4,
                                TranslationOptions.ValidationPolicy.MINIMUM_LETTER_DIGIT_V2,
                                TranslationOptions.AnnotationPolicy.NONE, (segment, text) -> published.add(text)))
                .hasMessage("PROGRESSIVE_FINAL_MISMATCH");
        assertThat(published).containsExactly("고양이", "개");
    }

    // 잘못된 UTF-8이 대체 문자로 복원되어 진행 콜백에 전달되지 않아야 한다.
    @Test
    void malformedUtf8CannotBePublishedAsReplacementCharacters() throws Exception {
        // 정상 이벤트 틀 안에 잘못된 UTF-8 바이트만 넣어 문자열 디코딩 단계의 거절을 확인한다.
        start(exchange -> {
            exchange.getRequestBody().readAllBytes();
            exchange.getResponseHeaders().set("Content-Type", "text/event-stream");
            exchange.sendResponseHeaders(200, 0);
            var output = exchange.getResponseBody();
            output.write("data: {\"type\":\"field\",\"key\":\"s0\",\"value\":\"".getBytes(StandardCharsets.UTF_8));
            output.write(new byte[] {(byte) 0xC3, (byte) 0x28});
            output.write("\"}\n\n".getBytes(StandardCharsets.UTF_8));
            output.close();
        });
        var published = new ArrayList<String>();
        assertThatThrownBy(
                ()
                        -> adapter().translateProgressive(null, "call:0:0", items, List.of(), Map.of(), 10_000,
                                TranslationOptions.ResponseShape.KEYED_V4,
                                TranslationOptions.ValidationPolicy.MINIMUM_LETTER_DIGIT_V2,
                                TranslationOptions.AnnotationPolicy.NONE, (segment, text) -> published.add(text)))
                .hasMessage("AI_TRANSPORT_UNAVAILABLE");
        assertThat(published).isEmpty();
    }

    // 격리된 HTTP 스텁에만 연결하고 고정된 모델·권한 프로필과 점진 실행 기능을 사용하도록 시험 어댑터를 구성한다.
    private OpenAiExecutionAdapter adapter() {
        var adapter = new OpenAiExecutionAdapter(json, "http://127.0.0.1:" + server.getAddress().getPort(),
                "synthetic-novel-key", "expected-model", "speech-model", "LUNA", true);
        adapter.configureProfile(new NovelAiProfile("sol-6.1-low-v1", "2026-10-04.1", "low", "default", 32768));
        adapter.configureProgressiveA(true);
        return adapter;
    }

    // 빈 값으로 판정된 문장만 실패로 남기고, 뒤이어 도착한 정상 문장은 진행과 최종 결과에서 보존한다.
    @Test
    void identifiedBlankDoesNotDiscardLaterNormalFields() throws Exception {
        // 정상 필드, 빈 값에 대한 식별 오류, 최종 결과를 같은 스트림에 담아 문장별 판정을 검증한다.
        start(exchange -> {
            exchange.getRequestBody().readAllBytes();
            exchange.sendResponseHeaders(200, 0);
            var output = exchange.getResponseBody();
            output.write((field("s1", "개")
                    + "data: {\"type\":\"field-error\",\"key\":\"s0\",\"code\":\"PROGRESSIVE_VALUE_BLANK\"}\n\n"
                    + result(Map.of("s0", " ", "s1", "개")))
                            .getBytes(StandardCharsets.UTF_8));
            output.close();
        });
        var failed = new ArrayList<String>();
        var accepted = new ArrayList<String>();
        var translation = adapter().translateProgressive(null, "call", items, List.of(), Map.of(), 2000,
                TranslationOptions.ResponseShape.KEYED_V4, TranslationOptions.ValidationPolicy.MINIMUM_LETTER_DIGIT_V2,
                TranslationOptions.AnnotationPolicy.NONE,
                (segment, value) -> accepted.add(value), (segment, code) -> failed.add(segment.id()));
        assertThat(accepted).containsExactly("개");
        assertThat(failed).containsExactly(items.getFirst().id());
        assertThat(translation.items()).containsOnlyKeys(items.getLast().id());
    }

    // 응답 헤더가 도착한 뒤 본문이 멈춰도 전체 요청 기한을 지키고 작업을 종료하는지 확인한다.
    @Test
    void stalledBodyHonorsWholeDeadlineAfterHeaders() throws Exception {
        // 헤더와 연결 표시를 먼저 전송한 뒤 본문만 늦춰 요청 전체 기한이 적용되는지 확인한다.
        start(exchange -> {
            exchange.getRequestBody().readAllBytes();
            exchange.sendResponseHeaders(200, 0);
            exchange.getResponseBody().write(": connected\n\n".getBytes(StandardCharsets.UTF_8));
            exchange.getResponseBody().flush();
            Thread.sleep(1500);
            exchange.close();
        });
        long started = System.nanoTime();
        assertThatThrownBy(()
                                   -> adapter().translateProgressive(null, "call", items, List.of(), Map.of(), 150,
                                           TranslationOptions.ResponseShape.KEYED_V4,
                                           TranslationOptions.ValidationPolicy.MINIMUM_LETTER_DIGIT_V2,
                                           TranslationOptions.AnnotationPolicy.NONE, (segment, value) -> {}))
                .isInstanceOf(NovelProblem.class);
        assertThat(TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - started)).isLessThan(1000);
    }

    // 지정한 핸들러를 루프백의 임시 포트에서만 시작한다. 필요하면 같은 테스트에서 스트림 전송 오류가 나도록 제어할 수 있다.
    private void start(ExchangeHandler handler) throws Exception {
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/internal/v1/model/execute-profile-stream", exchange -> {
            try {
                handler.handle(exchange);
            } catch (Exception error) {
                exchange.close();
            }
        });

        // 요청 핸들러가 등록된 뒤에만 테스트가 로컬 포트로 접속할 수 있게 서버를 시작한다.
        server.start();
    }

    private String field(String key, String value) throws Exception {
        return "data: " + json.writeValueAsString(Map.of("type", "field", "key", key, "value", value)) + "\n\n";
    }

    private String result(Map<String, String> translated) throws Exception {
        Map<String, Object> response = Map.ofEntries(Map.entry("output", translated), Map.entry("inputTokens", 10),
                Map.entry("outputTokens", 10), Map.entry("provider", "openai"), Map.entry("model", "expected-model"),
                Map.entry("providerCalls", 1), Map.entry("profileId", "sol-6.1-low-v1"),
                Map.entry("profileVersion", "2026-10-04.1"), Map.entry("reasoningEffort", "low"),
                Map.entry("serviceTier", "default"), Map.entry("cachedInputTokens", 0), Map.entry("reasoningTokens", 0),
                Map.entry("metadata", Map.of()));
        return "data: " + json.writeValueAsString(Map.of("type", "result", "result", response)) + "\n\n";
    }

    private interface ExchangeHandler {
        void handle(com.sun.net.httpserver.HttpExchange exchange) throws Exception;
    }
}
