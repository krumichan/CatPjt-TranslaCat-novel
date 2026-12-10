package jp.co.translacat.novel;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.sun.net.httpserver.HttpServer;
import io.jsonwebtoken.Jwts;
import io.jsonwebtoken.security.Keys;
import jp.co.translacat.novel.application.NovelPorts;
import jp.co.translacat.novel.infrastructure.http.BoundedHttp;
import jp.co.translacat.novel.infrastructure.source.SyosyetuSourceAdapter;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;
import org.springframework.context.annotation.Primary;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import static org.assertj.core.api.Assertions.*;

/** 실제 loopback HTTP/인증/계획/DB 경로의 무과금 fault fixture. OpenAI 실측이 아니다. */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
        properties = {"spring.datasource.url=jdbc:h2:mem:novel-http-fault;DB_CLOSE_DELAY=-1",
                "novel.internal.secret-base64=MDEyMzQ1Njc4OWFiY2RlZjAxMjM0NTY3ODlhYmNkZWY=", "novel.ai.enabled=true",
                "novel.ai.api-key=local-test-only", "novel.ai.model=test-openai", "novel.ai.speech-model=test-speech",
                "novel.translation.planner=BALANCED", "novel.translation.requested-chunks=10",
                "novel.translation.concurrency=10", "novel.translation.response-shape=KEYED_V3"})
@Import(LocalHttpFailureIntegrationTest.SourceFixture.class)
class LocalHttpFailureIntegrationTest {
    private static final ObjectMapper JSON = new ObjectMapper();
    private static final byte[] KEY = Base64.getDecoder().decode("MDEyMzQ1Njc4OWFiY2RlZjAxMjM0NTY3ODlhYmNkZWY=");
    private static final HttpClient HTTP = HttpClient.newHttpClient();
    private static final AtomicInteger ACTIVE = new AtomicInteger(), MAXIMUM = new AtomicInteger(),
                                       CALLS = new AtomicInteger(), SOURCES = new AtomicInteger();
    private static final AtomicLong DELAY = new AtomicLong(100);
    private static final AtomicInteger SPEECH_CALLS = new AtomicInteger(), SPEECH_ACTIVE = new AtomicInteger(),
                                       SPEECH_MAX = new AtomicInteger();
    private static final CopyOnWriteArrayList<Long> SPEECH_STARTS = new CopyOnWriteArrayList<>();
    private static final ConcurrentHashMap<String, AtomicInteger> BY_JOB = new ConcurrentHashMap<>();
    private static final ExecutorService HANDLERS =
            Executors.newFixedThreadPool(16, Thread.ofPlatform().daemon().factory());
    private static final HttpServer FIXTURE = fixture();
    @LocalServerPort int port;

    // 임시 loopback 서버에 원문·번역·음성 응답을 등록하고 실제 공급자 요청 없이 동시성 지표를 수집한다.
    private static HttpServer fixture() {
        try {
            var server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
            server.setExecutor(HANDLERS);
            // 원문 계약에 필요한 최소 HTML을 같은 경로에서 반환하고 요청 횟수로 캐시 동작을 확인한다.
            server.createContext("/fixture/source", exchange -> {
                SOURCES.incrementAndGet();
                String html = "<h1 class='p-novel__title'>無課金 HTTP fixture</h1><div class='js-novel-text'>"
                        + "<p>雨が屋根から落ちた。</p>".repeat(10) + "</div>";
                byte[] bytes = html.getBytes(StandardCharsets.UTF_8);
                exchange.sendResponseHeaders(200, bytes.length);
                exchange.getResponseBody().write(bytes);
                exchange.close();
            });

            // 요청을 해석한 뒤 작업별 호출과 활성 수를 먼저 계측해 실제 전송된 요청만 집계한다.
            server.createContext("/internal/v1/model/execute", exchange -> {
                JsonNode command = JSON.readTree(exchange.getRequestBody());
                String job = command.path("traceId").asText().split(":")[0];
                BY_JOB.computeIfAbsent(job, ignored -> new AtomicInteger()).incrementAndGet();
                CALLS.incrementAndGet();
                MAXIMUM.accumulateAndGet(ACTIVE.incrementAndGet(), Math::max);
                try {
                    // 슬롯이 겹치는 시간을 만든 뒤 실제 청크의 ID로 응답하여 계획과 저장 경로를 그대로 통과한다.
                    Thread.sleep(DELAY.get());
                    JsonNode data = JSON.readTree(command.path("messages").get(0).path("content").asText());
                    Map<String, String> output = new LinkedHashMap<>();
                    data.path("items").forEach(item -> output.put(item.path("id").asText(), "비가 지붕에서 떨어졌다."));
                    byte[] bytes = JSON.writeValueAsBytes(Map.of("output", output, "provider", "openai", "model",
                            "test-openai", "providerCalls", 1, "inputTokens", 10, "outputTokens", 10));
                    exchange.sendResponseHeaders(200, bytes.length);
                    exchange.getResponseBody().write(bytes);
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                } finally {
                    ACTIVE.decrementAndGet();
                    exchange.close();
                }
            });

            // 음성 시작 시간을 활성 상태보다 앞서 기록해 중단 전후에 새 요청이 시작됐는지 확인한다.
            server.createContext("/internal/v1/speech/synthesize", exchange -> {
                JSON.readTree(exchange.getRequestBody());
                SPEECH_CALLS.incrementAndGet();
                SPEECH_STARTS.add(System.nanoTime());
                SPEECH_MAX.accumulateAndGet(SPEECH_ACTIVE.incrementAndGet(), Math::max);
                try {
                    Thread.sleep(500);
                    byte[] wav = new byte[44];
                    System.arraycopy("RIFF".getBytes(StandardCharsets.US_ASCII), 0, wav, 0, 4);
                    System.arraycopy("WAVE".getBytes(StandardCharsets.US_ASCII), 0, wav, 8, 4);
                    byte[] bytes = JSON.writeValueAsBytes(Map.of("audioBase64", Base64.getEncoder().encodeToString(wav),
                            "contentType", "audio/wav", "durationSeconds", 0, "provider", "openai", "model",
                            "test-speech", "providerCalls", 1));
                    exchange.sendResponseHeaders(200, bytes.length);
                    exchange.getResponseBody().write(bytes);
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                } finally {
                    SPEECH_ACTIVE.decrementAndGet();
                    exchange.close();
                }
            });

            // 세 계약을 등록한 뒤 포트를 열어 Spring이 연결 주소를 가져갈 때 모든 경로를 사용할 수 있게 한다.
            server.start();
            return server;
        } catch (Exception exception) {
            throw new ExceptionInInitializerError(exception);
        }
    }

    // Spring의 모델 실행 포트에 테스트 서버의 할당된 주소를 주입해 외부 호출을 막는다.
    @DynamicPropertySource
    static void properties(DynamicPropertyRegistry registry) {
        registry.add("novel.ai.base-url", () -> "http://127.0.0.1:" + FIXTURE.getAddress().getPort());
    }
    @TestConfiguration(proxyBeanMethods = false)
    static class SourceFixture {
        // 합성 HTML도 실제 HTTP 제한과 원문 파서를 거치도록 Source 포트를 임시 서버 연결로 교체한다.
        @Bean
        @Primary
        NovelPorts.Source sourceFixture() {
            return key -> {
                try {
                    var request = HttpRequest
                                          .newBuilder(URI.create("http://127.0.0.1:" + FIXTURE.getAddress().getPort()
                                                  + "/fixture/source"))
                                          .GET()
                                          .build();

                    // 응답 크기와 시간을 제한해 원문을 읽은 뒤, 같은 회차 키로 파싱해 반환한다.
                    var response = BoundedHttp.send(HTTP, request, 100000, 3000);
                    return new SyosyetuSourceAdapter().parse(key, new String(response.body(), StandardCharsets.UTF_8));
                } catch (Exception exception) {
                    throw new IllegalStateException("LOCAL_SOURCE_FIXTURE_FAILED", exception);
                }
            };
        }
    }

    // 모든 HTTP 검증이 종료되면 새 연결을 받지 않도록 서버를 먼저 멈춘 뒤 실행 스레드를 정리한다.
    @AfterAll
    static void stop() {
        FIXTURE.stop(0);
        HANDLERS.shutdownNow();
    }

    // 첫 조회에서 원문을 받아 저장하고, 다음 조회는 그 버전을 재사용하며 모델 호출을 시작하지 않는지 확인한다.
    @Test
    void sourceIncludedHttpReadAndWarmReadHaveNoModelCallsAndDistinctSourceSpans() throws Exception {
        int calls = CALLS.get(), sources = SOURCES.get();

        // 첫 조회에만 원문 수신·저장 시간이 기록돼야 한다.
        JsonNode first = request("GET", "101/reader", null, 1, 200);
        assertThat(first.path("timings").path("sourceFetchIncluded").asBoolean()).isTrue();
        assertThat(first.path("timings").path("sourceFetchParseMs").asDouble()).isPositive();
        assertThat(first.path("timings").path("sourceCommitMs").asDouble()).isPositive();

        // 동일 회차와 이용자로 다시 조회해 원문을 요청한 횟수와 읽기 버전이 유지되는지 확인한다.
        JsonNode warm = request("GET", "101/reader", null, 1, 200);
        assertThat(warm.path("timings").path("sourceFetchIncluded").asBoolean()).isFalse();
        assertThat(warm.path("revision")).isEqualTo(first.path("revision"));
        assertThat(SOURCES.get() - sources).isEqualTo(1);
        assertThat(CALLS.get()).isEqualTo(calls);
        System.out.println("LOCAL_HTTP_FIXTURE_SOURCE "
                + JSON.writeValueAsString(
                        Map.of("externalAiCalls", 0, "sourceFixtureHttpRequests", SOURCES.get() - sources,
                                "coldTimings", first.path("timings"), "warmTimings", warm.path("timings"))));
    }

    // 서로 다른 회차는 전역 HTTP 동시 실행을 10개로 제한하고, 같은 회차의 중복 요청은 하나의 작업을 공유하는지 확인한다.
    @Test
    void oneTwoAndFourEpisodesUseAtMostTenActualHttpCallsAndDuplicateStartsShareOneJob() throws Exception {
        DELAY.set(100);
        MAXIMUM.set(0);

        // 각 회차 수에서 요청을 먼저 시작하고 완료를 나중에 기다려 실제 전송이 겹치게 만든다.
        for (int count : List.of(1, 2, 4)) {
            List<JsonNode> starts = new ArrayList<>();
            int firstEpisode = 210 + count * 10;
            for (int index = 0; index < count; index++)
                starts.add(start(firstEpisode + index, 1));
            for (int index = 0; index < starts.size(); index++) {
                var completed = await(firstEpisode + index, 1, starts.get(index).path("jobId").asText());
                assertThat(completed.path("state").asText()).isEqualTo("SUCCEEDED");
                assertThat(completed.path("execution").path("actualN").asInt()).isEqualTo(10);
                assertThat(BY_JOB.get(completed.path("jobId").asText()).get()).isEqualTo(10);
            }
        }

        // 전역 동시 실행을 검증한 뒤 같은 회차와 버전에서 멱등 키가 다른 요청의 합류를 따로 확인한다.
        assertThat(MAXIMUM.get()).isEqualTo(10);
        JsonNode source = request("GET", "205/reader", null, 2, 200);
        try (var pool = Executors.newVirtualThreadPerTaskExecutor()) {
            List<Future<JsonNode>> duplicates = new ArrayList<>();
            for (int i = 0; i < 12; i++)
                duplicates.add(pool.submit(()
                                                   -> request("POST", "205/translations",
                                                           Map.of("revision", source.path("revision").asText(),
                                                                   "idempotencyKey", UUID.randomUUID().toString()),
                                                           2, 200)));

            // 각 요청이 돌려준 ID를 수집한 뒤, 공유한 작업에서만 10개의 청크가 전송됐는지 확인한다.
            Set<String> ids = new HashSet<>();
            for (var future : duplicates)
                ids.add(future.get(3, TimeUnit.SECONDS).path("jobId").asText());
            assertThat(ids).hasSize(1);
            String job = ids.iterator().next();
            assertThat(await(205, 2, job).path("state").asText()).isEqualTo("SUCCEEDED");
            assertThat(BY_JOB.get(job).get()).isEqualTo(10);
            System.out.println("LOCAL_HTTP_FIXTURE_CONCURRENCY "
                    + JSON.writeValueAsString(Map.of("externalAiCalls", 0, "distinctEpisodeScenarios", List.of(1, 2, 4),
                            "observedHttpMaxConcurrency", MAXIMUM.get(), "duplicateStarts", 12, "duplicateJobIds",
                            ids.size(), "duplicateProviderFixtureCalls", BY_JOB.get(job).get())));
        }
    }

    // 대기 중 취소는 모델 전송 전에 처리하고, 완료한 번역을 취소해도 저장된 결과는 유지하는지 확인한다.
    @Test
    void queuedCancellationPreventsHttpTransmissionAndCompletedCancellationKeepsAllValues() throws Exception {
        DELAY.set(1200);
        // 첫 회차에서 슬롯을 다 채워 두 번째 회차가 취소 요청을 받을 때까지 대기하도록 한다.
        JsonNode blocker = start(301, 3);
        long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(4);
        while (ACTIVE.get() < 10 && System.nanoTime() < end)
            Thread.sleep(5);
        assertThat(ACTIVE.get()).isEqualTo(10);

        // 대기 작업에 대해 다른 이용자의 취소는 숨기고 소유자의 취소만 적용하는지 확인한다.
        JsonNode target = start(302, 3);
        String job = target.path("jobId").asText();
        request("POST", "302/translations/" + job + "/cancel", null, 4, 404);
        assertThat(request("POST", "302/translations/" + job + "/cancel", null, 3, 200).path("state").asText())
                .isEqualTo("CANCELLED");

        // 슬롯이 풀린 뒤 대기 작업의 전송 기록이 없고 완료 작업에 대한 취소가 기존 내용을 보존하는지 확인한다.
        var complete = await(301, 3, blocker.path("jobId").asText());
        assertThat(complete.path("state").asText()).isEqualTo("SUCCEEDED");
        assertThat(BY_JOB.get(job)).isNull();
        JsonNode kept = request("POST", "301/translations/" + blocker.path("jobId").asText() + "/cancel", null, 3, 200);
        assertThat(kept.path("state").asText()).isEqualTo("SUCCEEDED");
        assertThat(kept.path("segments")).isEqualTo(complete.path("segments"));
        System.out.println("LOCAL_HTTP_FIXTURE_CANCEL "
                + JSON.writeValueAsString(Map.of("externalAiCalls", 0, "cancelledQueuedJobHttpCalls", 0,
                        "completedValuesPreserved", true, "foreignActorDenied", true)));
        DELAY.set(100);
    }

    // 같은 음원 요청의 합류, 생성 슬롯 초과와 응답 중단 뒤의 요청 수를 실제 loopback 요청으로 검증한다.
    @Test
    void audioBurstHasNoDeferredGenerationAndClientAbortDoesNotStartAnotherPart() throws Exception {
        JsonNode source = request("GET", "401/reader", null, 5, 200);
        Map<String, Object> audio = Map.of("revision", source.path("revision").asText(), "segmentId",
                source.path("segments").get(0).path("id").asText(), "language", "ja", "partIndex", 0);
        int initial = SPEECH_CALLS.get();
        try (var pool = Executors.newVirtualThreadPerTaskExecutor()) {
            // 같은 이용자의 요청을 한 번에 열어 동일 캐시 키에 대한 음성 생성이 한 건으로 합쳐지는지 확인한다.
            var gate = new CountDownLatch(1);
            List<Future<JsonNode>> duplicate = new ArrayList<>();
            for (int i = 0; i < 24; i++)
                duplicate.add(pool.submit(() -> {
                    gate.await();
                    return request("POST", "401/audio", audio, 5, 200);
                }));
            gate.countDown();
            for (var future : duplicate)
                assertThat(future.get(3, TimeUnit.SECONDS).path("partCount").asInt()).isEqualTo(1);
            assertThat(SPEECH_CALLS.get() - initial).isEqualTo(1);
            assertThat(request("POST", "401/audio", audio, 5, 200).path("cacheDisposition").asText()).isEqualTo("HIT");

            // 이용자가 다른 두 요청을 실제로 전송한 뒤 세 번째를 보내 음성 슬롯 초과가 즉시 429인지 확인한다.
            var first = pool.submit(() -> request("POST", "401/audio", audio, 6, 200));
            var second = pool.submit(() -> request("POST", "401/audio", audio, 7, 200));
            awaitSpeechActive(2);
            request("POST", "401/audio", audio, 8, 429);
            first.get(3, TimeUnit.SECONDS);
            second.get(3, TimeUnit.SECONDS);
            assertThat(SPEECH_MAX.get()).isEqualTo(2);
            assertThat(SPEECH_CALLS.get() - initial).isEqualTo(3);

            // 스텁에 이미 도착한 뒤 요청을 중단해야 새 전송 금지와 기존 음원의 저장·재사용을 구분할 수 있다.
            var aborted = HTTP.sendAsync(
                    buildRequest("POST", "401/audio", audio, 9), HttpResponse.BodyHandlers.ofByteArray());
            awaitSpeechActive(1);
            long stopAt = System.nanoTime();
            aborted.cancel(true);
            awaitSpeechActive(0);
            assertThat(SPEECH_STARTS.stream().filter(time -> time > stopAt).count()).isZero();
            assertThat(SPEECH_CALLS.get() - initial).isEqualTo(4);
            JsonNode replay = request("POST", "401/audio", audio, 9, 200);
            assertThat(replay.path("cacheDisposition").asText()).isIn("HIT", "COALESCED");
            assertThat(SPEECH_CALLS.get() - initial).isEqualTo(4);
        }

        // 번역이 공용 슬롯을 모두 잡은 경우도 따로 만든다. 슬롯이 나중에 열려도 거절된 음성이 전송되면 안 된다.
        DELAY.set(1200);
        JsonNode blocker = start(402, 10);
        long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(4);
        while (ACTIVE.get() < 10 && System.nanoTime() < end)
            Thread.sleep(5);
        assertThat(ACTIVE.get()).isEqualTo(10);
        int beforeRejected = SPEECH_CALLS.get();
        request("POST", "401/audio", audio, 11, 429);
        assertThat(await(402, 10, blocker.path("jobId").asText()).path("state").asText()).isEqualTo("SUCCEEDED");
        assertThat(SPEECH_CALLS.get()).isEqualTo(beforeRejected);
        DELAY.set(100);
        System.out.println("LOCAL_HTTP_FIXTURE_AUDIO "
                + JSON.writeValueAsString(
                        Map.of("externalAiCalls", 0, "duplicateStarts", 24, "duplicateStubSpeechCalls", 1,
                                "maximumStubSpeechConcurrency", SPEECH_MAX.get(), "globalFullDeferredSpeechCalls", 0,
                                "postAbortNewSpeechCalls", 0, "alreadyTransmittedRequestCompletedAndReused", true,
                                "scope", "HTTP fixture; no FE UI or actual OpenAI claim")));
    }

    // 음성 요청의 실제 활성 수가 기대값에 도달할 때까지 최대 3초 기다린다. 이후 단계의 시작점을 고정한다.
    private void awaitSpeechActive(int expected) throws InterruptedException {
        long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
        while (SPEECH_ACTIVE.get() != expected && System.nanoTime() < end)
            Thread.sleep(5);
        assertThat(SPEECH_ACTIVE.get()).isEqualTo(expected);
    }

    // 이용자가 읽은 최신 원문 버전을 고정한 뒤 새 멱등 키로 번역을 시작하고 JSON 응답을 돌려준다.
    private JsonNode start(int episode, long actor) throws Exception {
        JsonNode source = request("GET", episode + "/reader", null, actor, 200);
        return request("POST", episode + "/translations",
                Map.of("revision", source.path("revision").asText(), "idempotencyKey", UUID.randomUUID().toString()),
                actor, 200);
    }

    // 대기 또는 실행 중인 작업만 최대 10초 조회한다. 처음 관측된 종료 상태를 반환하고 초과 시 테스트를 실패시킨다.
    private JsonNode await(int episode, long actor, String job) throws Exception {
        long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        JsonNode result;
        do {
            result = request("GET", episode + "/translations/" + job, null, actor, 200);
            if (!List.of("RUNNING", "QUEUED").contains(result.path("state").asText()))
                return result;
            Thread.sleep(20);
        } while (System.nanoTime() < end);
        throw new AssertionError("LOCAL_JOB_TIMEOUT");
    }

    // 요청을 보내고 HTTP 상태와 추적 헤더 반송을 먼저 검증한 뒤 본문을 JSON으로 해석한다.
    private JsonNode request(String method, String path, Object body, long actor, int expectedStatus) throws Exception {
        HttpRequest request = buildRequest(method, path, body, actor);
        var response = HTTP.send(request, HttpResponse.BodyHandlers.ofByteArray());
        assertThat(response.statusCode()).isEqualTo(expectedStatus);
        assertThat(response.headers().firstValue("X-Novel-Trace-Id"))
                .contains(request.headers().firstValue("X-Novel-Trace-Id").orElseThrow());
        return JSON.readTree(response.body());
    }

    // 지정한 테스트 이용자의 단기 내부 토큰과 요청별 추적 ID를 붙인 loopback 요청을 만들며 전송은 호출자가 한다.
    private HttpRequest buildRequest(String method, String path, Object body, long actor) throws Exception {
        Instant now = Instant.now();
        String token = Jwts.builder()
                               .issuer("translacat-be")
                               .audience()
                               .add("translacat-novel")
                               .and()
                               .subject(Long.toString(actor))
                               .claim("service", "translacat-be")
                               .claim("tokenUse", "novel-internal")
                               .claim("roles", List.of("ADMIN"))
                               .issuedAt(Date.from(now))
                               .expiration(Date.from(now.plusSeconds(60)))
                               .signWith(Keys.hmacShaKeyFor(KEY), Jwts.SIG.HS256)
                               .compact();

        // 인증 정보가 준비된 뒤 실제 요청의 추적 ID를 새로 부여해 응답과 일대일로 비교한다.
        String trace = UUID.randomUUID().toString();
        var builder = HttpRequest
                              .newBuilder(URI.create("http://127.0.0.1:" + port
                                      + "/internal/v1/novel/syosyetu/n2604qf/episodes/" + path))
                              .header("Authorization", "Bearer " + token)
                              .header("X-Novel-Trace-Id", trace)
                              .header("Content-Type", "application/json");
        builder.method(method,
                body == null ? HttpRequest.BodyPublishers.noBody()
                             : HttpRequest.BodyPublishers.ofByteArray(JSON.writeValueAsBytes(body)));
        return builder.timeout(java.time.Duration.ofSeconds(5)).build();
    }
}
