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

    private static HttpServer fixture() {
        try {
            var server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
            server.setExecutor(HANDLERS);
            server.createContext("/fixture/source", exchange -> {
                SOURCES.incrementAndGet();
                String html = "<h1 class='p-novel__title'>無課金 HTTP fixture</h1><div class='js-novel-text'>"
                        + "<p>雨が屋根から落ちた。</p>".repeat(10) + "</div>";
                byte[] bytes = html.getBytes(StandardCharsets.UTF_8);
                exchange.sendResponseHeaders(200, bytes.length);
                exchange.getResponseBody().write(bytes);
                exchange.close();
            });
            server.createContext("/internal/v1/model/execute", exchange -> {
                JsonNode command = JSON.readTree(exchange.getRequestBody());
                String job = command.path("traceId").asText().split(":")[0];
                BY_JOB.computeIfAbsent(job, ignored -> new AtomicInteger()).incrementAndGet();
                CALLS.incrementAndGet();
                MAXIMUM.accumulateAndGet(ACTIVE.incrementAndGet(), Math::max);
                try {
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
            server.start();
            return server;
        } catch (Exception exception) {
            throw new ExceptionInInitializerError(exception);
        }
    }

    @DynamicPropertySource
    static void properties(DynamicPropertyRegistry registry) {
        registry.add("novel.ai.base-url", () -> "http://127.0.0.1:" + FIXTURE.getAddress().getPort());
    }
    @TestConfiguration(proxyBeanMethods = false)
    static class SourceFixture {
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
                    var response = BoundedHttp.send(HTTP, request, 100000, 3000);
                    return new SyosyetuSourceAdapter().parse(key, new String(response.body(), StandardCharsets.UTF_8));
                } catch (Exception exception) {
                    throw new IllegalStateException("LOCAL_SOURCE_FIXTURE_FAILED", exception);
                }
            };
        }
    }
    @AfterAll
    static void stop() {
        FIXTURE.stop(0);
        HANDLERS.shutdownNow();
    }

    @Test
    void sourceIncludedHttpReadAndWarmReadHaveNoModelCallsAndDistinctSourceSpans() throws Exception {
        int calls = CALLS.get(), sources = SOURCES.get();
        JsonNode first = request("GET", "101/reader", null, 1, 200);
        assertThat(first.path("timings").path("sourceFetchIncluded").asBoolean()).isTrue();
        assertThat(first.path("timings").path("sourceFetchParseMs").asDouble()).isPositive();
        assertThat(first.path("timings").path("sourceCommitMs").asDouble()).isPositive();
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

    @Test
    void oneTwoAndFourEpisodesUseAtMostTenActualHttpCallsAndDuplicateStartsShareOneJob() throws Exception {
        DELAY.set(100);
        MAXIMUM.set(0);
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

    @Test
    void queuedCancellationPreventsHttpTransmissionAndCompletedCancellationKeepsAllValues() throws Exception {
        DELAY.set(1200);
        JsonNode blocker = start(301, 3);
        long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(4);
        while (ACTIVE.get() < 10 && System.nanoTime() < end)
            Thread.sleep(5);
        assertThat(ACTIVE.get()).isEqualTo(10);
        JsonNode target = start(302, 3);
        String job = target.path("jobId").asText();
        request("POST", "302/translations/" + job + "/cancel", null, 4, 404);
        assertThat(request("POST", "302/translations/" + job + "/cancel", null, 3, 200).path("state").asText())
                .isEqualTo("CANCELLED");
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

    @Test
    void audioBurstHasNoDeferredGenerationAndClientAbortDoesNotStartAnotherPart() throws Exception {
        JsonNode source = request("GET", "401/reader", null, 5, 200);
        Map<String, Object> audio = Map.of("revision", source.path("revision").asText(), "segmentId",
                source.path("segments").get(0).path("id").asText(), "language", "ja", "partIndex", 0);
        int initial = SPEECH_CALLS.get();
        try (var pool = Executors.newVirtualThreadPerTaskExecutor()) {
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

            var first = pool.submit(() -> request("POST", "401/audio", audio, 6, 200));
            var second = pool.submit(() -> request("POST", "401/audio", audio, 7, 200));
            awaitSpeechActive(2);
            request("POST", "401/audio", audio, 8, 429);
            first.get(3, TimeUnit.SECONDS);
            second.get(3, TimeUnit.SECONDS);
            assertThat(SPEECH_MAX.get()).isEqualTo(2);
            assertThat(SPEECH_CALLS.get() - initial).isEqualTo(3);

            // Abort after the stub's admission proves only already-transmitted work may finish/cache.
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

    private void awaitSpeechActive(int expected) throws InterruptedException {
        long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
        while (SPEECH_ACTIVE.get() != expected && System.nanoTime() < end)
            Thread.sleep(5);
        assertThat(SPEECH_ACTIVE.get()).isEqualTo(expected);
    }

    private JsonNode start(int episode, long actor) throws Exception {
        JsonNode source = request("GET", episode + "/reader", null, actor, 200);
        return request("POST", episode + "/translations",
                Map.of("revision", source.path("revision").asText(), "idempotencyKey", UUID.randomUUID().toString()),
                actor, 200);
    }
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
    private JsonNode request(String method, String path, Object body, long actor, int expectedStatus) throws Exception {
        HttpRequest request = buildRequest(method, path, body, actor);
        var response = HTTP.send(request, HttpResponse.BodyHandlers.ofByteArray());
        assertThat(response.statusCode()).isEqualTo(expectedStatus);
        assertThat(response.headers().firstValue("X-Novel-Trace-Id"))
                .contains(request.headers().firstValue("X-Novel-Trace-Id").orElseThrow());
        return JSON.readTree(response.body());
    }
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
