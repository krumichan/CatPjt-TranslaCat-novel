package jp.co.translacat.novel.application;

import jakarta.annotation.PreDestroy;
import jp.co.translacat.novel.domain.*;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicLong;

@Service
public class NovelCommandService {
    private final NovelRepository store;
    private final NovelQueryService query;
    private final NovelPorts.Ai ai;
    private final long deadlineMillis;
    private final FairAiScheduler scheduler;
    private final boolean ownsScheduler;
    private final ExecutorService coordinators = Executors.newVirtualThreadPerTaskExecutor();
    private final Semaphore admittedJobs = new Semaphore(32);
    private final ConcurrentHashMap<String, FutureTask<Void>> runningJobs = new ConcurrentHashMap<>();
    private final Map<String, Map<String, String>> retainedResults =
            java.util.Collections.synchronizedMap(new LinkedHashMap<>());

    /** 전용 AI 스케줄러로 작업을 조정한다. 이 인스턴스를 종료하면 스케줄러도 함께 닫는다. */
    public NovelCommandService(NovelRepository store, NovelQueryService query, NovelPorts.Ai ai, long deadlineMillis) {
        this(store, query, ai, deadlineMillis, new FairAiScheduler(10, 256), true);
    }
    /** 스프링에서 공유 AI 스케줄러를 받는다. 이 인스턴스가 종료되어도 공유 스케줄러는 유지한다. */
    @Autowired
    public NovelCommandService(NovelRepository store, NovelQueryService query, NovelPorts.Ai ai,
            @Value("${novel.translation.deadline-millis:90000}") long deadlineMillis, FairAiScheduler scheduler) {
        this(store, query, ai, deadlineMillis, scheduler, false);
    }
    private NovelCommandService(NovelRepository store, NovelQueryService query, NovelPorts.Ai ai, long deadlineMillis,
            FairAiScheduler scheduler, boolean ownsScheduler) {
        this.store = store;
        this.query = query;
        this.ai = ai;
        this.deadlineMillis = Math.clamp(deadlineMillis, 100, 600_000);
        this.scheduler = scheduler;
        this.ownsScheduler = ownsScheduler;
    }

    /**
     * 현재 회차와 사용자 정책으로 번역 작업을 시작하거나 기존 작업을 조회한다.
     * 호출자가 지정한 원문 리비전이 현재 버전이어야 하며, 큐가 가득 차거나 재시도가 제한된 경우 업무 오류를 반환한다.
     * 반환하는 화면은 저장된 작업의 현재 상태이며, AI 처리의 완료는 별도로 조회한다.
     */
    public ReaderSnapshot start(EpisodeKey key, long actorId, String revision, String idempotencyKey, boolean retry) {
        // 현재 원문과 actor의 용어집을 고정한 뒤 같은 정책으로 계획과 캐시 identity를 만든다.
        long started = System.nanoTime();
        SourceEpisode source = query.requireCurrentRevision(key, revision);
        NovelRepository.Glossary glossary = store.glossary(key, actorId);
        var selection = query.resolve(source);
        if (selection.options().lengthPolicy() == TranslationOptions.LengthPolicy.QUALITY_LENGTH_V1
                && (deadlineMillis != 300_000 || scheduler.globalLimit() != 10)) {
            throw new NovelProblem("LENGTH_POLICY_EXECUTION_LIMIT_MISMATCH", 503);
        }

        long planningStarted = System.nanoTime();
        var plan = new TranslationPlanner().planResolved(source, selection, !glossary.terms().isEmpty());
        double planningMs = RequestTrace.elapsed(planningStarted);
        RequestTrace.duration("planningMs", planningStarted);

        // 중복 요청은 저장된 작업을 공유한다. 거절 우회와 누적 호출 상한 초과는 lease 전에 막는다.
        String cacheKey = query.cacheKey(key, source, actorId, glossary.version(), selection);
        NovelRepository.Job job = store.create(key, source, actorId, cacheKey, idempotencyKey);
        // A의 부분 prefix는 마지막 provider 응답 검증을 통과한 캐시가 아니다.
        // 미완료 suffix만 재요청하면 서로 다른 응답을 합쳐 전체 성공으로 승격할 수 있다.
        if (ai.progressiveAEnabled() && retry && "PARTIAL".equals(job.state()))
            throw new NovelProblem("PROGRESSIVE_PARTIAL_RETRY_UNSUPPORTED", 409);
        if (retry && job.errors().values().stream().anyMatch(code -> code.contains("REFUS")))
            throw new NovelProblem("PROVIDER_REFUSAL", 422);
        if (job.providerCalls() >= 256 && !List.of("SUCCEEDED", "RUNNING").contains(job.state()))
            throw new NovelProblem("JOB_CALL_BUDGET_EXHAUSTED", 429);

        String traceId = RequestTrace.idOrNew();

        // DB lease 소유자만 coordinator를 등록하고 취소·거절 경합에서도 회차 슬롯을 한 번만 반환한다.
        store.claim(cacheKey, retry, deadlineMillis + 5000).ifPresent(owner -> {
            if (!admittedJobs.tryAcquire()) {
                store.releaseRejected(owner);
                throw new NovelProblem("TRANSLATION_QUEUE_FULL", 429, true, 1000);
            }

            // 계획과 대기 시간까지 회차 기한에 포함한다. 실행과 실행 전 취소가 겹쳐도 획득한 슬롯은 한 번만 돌려준다.
            long deadline = started + TimeUnit.MILLISECONDS.toNanos(deadlineMillis);
            var released = new java.util.concurrent.atomic.AtomicBoolean();
            Runnable release = () -> {
                if (released.compareAndSet(false, true))
                    admittedJobs.release();
            };
            try {
                var telemetry = new JobTelemetry(store, owner, traceId, started, plan, planningMs,
                        scheduler.globalLimit(), deadlineMillis, ai.executionIdentity());
                FutureTask<Void> work = new FutureTask<>(() -> {
                    execute(owner, source, glossary, plan, traceId, deadline, telemetry);
                    return null;
                }) {
                    private volatile boolean entered;
                    @Override
                    public void run() {
                        entered = true;
                        try {
                            super.run();
                        } finally {
                            release.run();
                            runningJobs.remove(owner.id(), this);
                        }
                    }
                    @Override
                    protected void done() {
                        if (!entered)
                            release.run();
                        runningJobs.remove(owner.id(), this);
                    }
                };
                // 로컬 취소가 실행 대상을 찾을 수 있도록 작업을 먼저 등록한 뒤 코디네이터에 제출한다.
                runningJobs.put(owner.id(), work);
                coordinators.execute(work);
            } catch (RuntimeException exception) {
                release.run();
                FutureTask<Void> rejected = runningJobs.remove(owner.id());
                if (rejected != null)
                    rejected.cancel(false);
                store.releaseRejected(owner);
                throw exception;
            }
        });
        return query.snapshot(key, source, store.byCache(cacheKey).orElseThrow(), glossary.version());
    }

    /** 사용자의 회차 용어집을 예상 버전으로 갱신하고 저장된 버전을 반환한다. 현재 버전이 다르면 저장소가 거부한다. */
    public NovelRepository.Glossary glossary(
            EpisodeKey key, long actorId, String expectedVersion, Map<String, String> terms) {
        return store.saveGlossary(key, actorId, expectedVersion, terms);
    }

    /**
     * 사용자와 작업 ID에서 확인되는 실패 구간을 복구한다. 구간 ID를 생략하면 복구 가능한 실패를 모은다.
     * 요청 키로 중복 복구를 제어하고 즉시 현재 화면을 반환한다. 작업 슬롯을 얻지 못하면 큐 오류를 반환한다.
     */
    public ReaderSnapshot repair(
            EpisodeKey key, long actorId, String jobId, String revision, String requestKey, String segmentId) {
        // client가 보낸 문장·상태를 사용하지 않는다. 현재 actor/원문/정책과 저장된 실패만 복구 대상이다.
        ReaderSnapshot snapshot = query.status(key, actorId, jobId);
        SourceEpisode source = query.requireCurrentRevision(key, revision);
        NovelRepository.Job job = store.byId(key, jobId, actorId);
        List<String> targets = segmentId == null
                ? snapshot.segments()
                          .stream()
                          .filter(s
                                  -> s.status().equals("FAILED")
                                          && (s.errorCode() == null || !s.errorCode().contains("REFUS")))
                          .map(ReaderSnapshot.Segment::id)
                          .toList()
                : List.of(segmentId);

        // 후보를 저장된 결과에서 먼저 구성한다. 소유권을 새로 받은 요청에서만 복구를 예약한다.
        var claim = store.claimRepair(job, source, targets, requestKey, RequestTrace.idOrNew(), deadlineMillis + 5000);
        if (claim.claimed()) {
            var owner = claim.repair();
            if (!admittedJobs.tryAcquire()) {
                store.mergeRepair(owner, Map.of(), failureMap(owner.targetIds(), "TRANSLATION_QUEUE_FULL"), 0, 0);
                store.finishRepair(owner, source);
                throw new NovelProblem("TRANSLATION_QUEUE_FULL", 429);
            }

            long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(deadlineMillis);
            coordinators.submit(() -> {
                try {
                    executeRepair(key, actorId, job, source, owner, deadline);
                } finally {
                    admittedJobs.release();
                }
            });
        }
        return query.status(key, actorId, jobId);
    }

    // 복구 권한을 받은 구간에 결과를 병합한다. 외부 호출과 DB 커밋 사이에도 기한과 현재 번역 정책을 확인한다.
    private void executeRepair(EpisodeKey key, long actor, NovelRepository.Job job, SourceEpisode source,
            NovelRepository.Repair owner, long deadline) {
        Future<NovelPorts.Translation> call = null;
        long started = System.nanoTime();
        AtomicLong queueMillis = new AtomicLong(-1);
        var telemetry = new LinkedHashMap<String, Object>();
        telemetry.put("recoveryPolicyVersion", "selective-a-repair-v1");
        telemetry.put("profileIdentity", ai.executionIdentity());
        telemetry.put("contextNeighborDistance", 4);
        telemetry.put("contextCharacterLimit", 4000);
        telemetry.put("referenceLimit", 12);
        telemetry.put("referenceCharacterLimit", 8000);
        telemetry.put("providerFirstTokenMs", null);
        telemetry.put("traceId", owner.traceId());
        telemetry.put("callId", owner.id() + ":repair:0");
        try {
            // DB 저장만 실패한 검증 결과가 이 프로세스에 남아 있으면 외부 모델 없이 먼저 commit을 재시도한다.
            Map<String, String> retained = retained(job.cacheKey());
            Map<String, String> reusable = new LinkedHashMap<>();
            owner.targetIds().forEach(id -> {
                if (retained.containsKey(id))
                    reusable.put(id, retained.get(id));
            });
            if (!reusable.isEmpty()) {
                long commit = System.nanoTime();
                if (!store.mergeRepair(owner, reusable, Map.of(), 0, 0))
                    return;

                telemetry.put("retainedCommitMs", RequestTrace.elapsed(commit));
                telemetry.put("retainedResultCount", reusable.size());
                forget(job.cacheKey(), reusable.keySet());
            }
            var targets = source.segments()
                                  .stream()
                                  .filter(s -> owner.targetIds().contains(s.id()) && !reusable.containsKey(s.id()))
                                  .toList();
            if (targets.isEmpty())
                return;

            var options = query.resolve(source).options();
            var glossary = store.glossary(key, actor);
            var references = new ArrayList<Map<String, String>>();
            var contextSegments = new ArrayList<SourceEpisode.Segment>();
            int contextChars = 0, referenceChars = 0;
            // 가까운 원문과 이미 저장된 번역은 참고자료이며 target ID 집합에는 포함하지 않는다.
            var nearest =
                    source.segments()
                            .stream()
                            .filter(s -> !owner.targetIds().contains(s.id()))
                            .filter(s -> targets.stream().anyMatch(t -> Math.abs(t.order() - s.order()) <= 4))
                            .sorted(Comparator.comparingInt(s
                                    -> targets.stream().mapToInt(t -> Math.abs(t.order() - s.order())).min().orElse(0)))
                            .toList();
            for (var neighbor : nearest) {
                if (contextChars + neighbor.plainJa().length() <= 4000) {
                    contextSegments.add(neighbor);
                    contextChars += neighbor.plainJa().length();
                }
                String accepted = job.results().get(neighbor.id());
                if (accepted != null && references.size() < 12
                        && referenceChars + neighbor.plainJa().length() + accepted.length() <= 8000) {
                    references.add(Map.of("source", neighbor.plainJa(), "translation", accepted));
                    referenceChars += neighbor.plainJa().length() + accepted.length();
                }
            }
            var context = contextSegments.stream()
                                  .sorted(Comparator.comparingInt(SourceEpisode.Segment::order))
                                  .map(SourceEpisode.Segment::plainJa)
                                  .toList();
            call = scheduler.submitRepair(job.id(), deadline, queueMillis::set, () -> {
                // 실제 dispatch 직전 policy와 DB 소유권을 재검사한다. 자동 유료 재시도는 하지 않는다.
                if (!query.cacheKey(key, query.requireCurrentRevision(key, source.revision()), actor,
                                  store.glossary(key, actor).version())
                                .equals(job.cacheKey()))
                    throw new NovelProblem("TRANSLATION_POLICY_CHANGED", 409);
                if (!store.reserveRepairCall(owner))
                    throw new NovelProblem("REPAIR_LEASE_LOST", 409);
                return ai.repair(owner.traceId(), owner.id() + ":repair:0", targets, context, glossary.terms(),
                        references, Math.min(300_000, remaining(deadline)), options.responseShape(),
                        options.validationPolicy(), options.annotationPolicy());
            });

            // 외부 응답의 대상이 정확히 같고 내용도 검증된 뒤에만 다음 저장 시도에서 재사용할 수 있다.
            var translated = call.get(Math.max(1, remaining(deadline)), TimeUnit.MILLISECONDS);
            telemetry.putAll(translated.timings());
            telemetry.put("inputTokens", translated.inputTokens());
            telemetry.put("outputTokens", translated.outputTokens());
            long validationStarted = System.nanoTime();
            Set<String> expected =
                    targets.stream().map(SourceEpisode.Segment::id).collect(java.util.stream.Collectors.toSet());
            if (!translated.items().keySet().equals(expected))
                throw new NovelProblem("REPAIR_TARGET_MISMATCH", 502);

            TranslationContentGuard.validate(targets, translated.items(), options.validationPolicy());
            telemetry.put("novelValidationMs", RequestTrace.elapsed(validationStarted));
            remember(job.cacheKey(), translated.items());
            if (remaining(deadline) <= 0
                    || !query
                            .cacheKey(key, query.requireCurrentRevision(key, source.revision()), actor,
                                    store.glossary(key, actor).version())
                            .equals(job.cacheKey()))
                throw new NovelProblem("REPAIR_LEASE_LOST", 409);

            // 저장이 받아들인 결과만 임시 보존에서 제거한다. 소유권이 바뀌면 기존 검증 결과를 새 상태로 확정하지 않는다.
            long commit = System.nanoTime();
            if (store.mergeRepair(
                        owner, translated.items(), Map.of(), translated.inputTokens(), translated.outputTokens()))
                forget(job.cacheKey(), translated.items().keySet());
            telemetry.put("commitMs", RequestTrace.elapsed(commit));
        } catch (Exception exception) {
            // 실패 코드만 남기고 남은 호출을 취소한다. 인터럽트는 복구 작업을 호출한 쪽도 볼 수 있게 복원한다.
            Throwable cause = exception instanceof ExecutionException ? exception.getCause() : exception;
            String code = cause instanceof NovelProblem p                          ? p.code()
                    : cause instanceof org.springframework.dao.DataAccessException ? "DB_PERSISTENCE_FAILED"
                    : cause instanceof TimeoutException                            ? "JOB_DEADLINE_EXCEEDED"
                                                                                   : "REPAIR_EXECUTION_FAILED";
            telemetry.put("errorCode", code);
            try {
                store.mergeRepair(owner, Map.of(), failureMap(owner.targetIds(), code), 0, 0);
            } catch (org.springframework.dao.DataAccessException ignored) {
            }
            if (call != null && !call.isDone())
                call.cancel(true);
            if (cause instanceof InterruptedException)
                Thread.currentThread().interrupt();
        } finally {
            // 응답 또는 오류를 다룬 뒤 최종 상태를 먼저 닫는다. 진단 기록은 그 상태와 별개로 저장한다.
            try {
                store.finishRepair(owner, source);
            } catch (org.springframework.dao.DataAccessException ignored) { /* lease 만료 후 재연결에서 실패 확정 */
            }
            telemetry.put("novelQueueMs", queueMillis.get() < 0 ? null : queueMillis.get());
            telemetry.put("dispatched", queueMillis.get() >= 0);
            telemetry.put("elapsedMs", RequestTrace.elapsed(started));
            try {
                store.saveRepairDiagnostics(owner, telemetry);
            } catch (org.springframework.dao.DataAccessException ignored) { /* 미관측 계측은 만들지 않는다. */
            }
        }
    }

    // 같은 회차 오류를 실패한 구간 ID별 값으로 만들고 저장소 병합에 전달한다.
    private Map<String, String> failureMap(List<String> ids, String code) {
        Map<String, String> result = new HashMap<>();
        ids.forEach(id -> result.put(id, code));
        return result;
    }

    // DB에 쓰지 못한 검증 결과를 제한된 메모리에 보존한다. 이미 보존한 같은 구간의 결과를 교체하지 않는다.
    private void remember(String cache, Map<String, String> values) {
        synchronized (retainedResults) {
            if (!retainedResults.containsKey(cache) && retainedResults.size() >= 32)
                retainedResults.remove(retainedResults.keySet().iterator().next());
            var existing = retainedResults.computeIfAbsent(cache, ignored -> new HashMap<>());
            values.forEach(existing::putIfAbsent);
            if (existing.values().stream().mapToLong(String::length).sum() > 1_500_000)
                retainedResults.remove(cache);
        }
    }

    // 저장 재시도에 필요한 보존분을 복사해 이후 등록·정리 작업과 독립된 스냅샷을 반환한다.
    private Map<String, String> retained(String cache) {
        synchronized (retainedResults) {
            return Map.copyOf(retainedResults.getOrDefault(cache, Map.of()));
        }
    }

    // 저장이 확정된 구간만 제거하고 모든 구간이 정리되면 묶음도 제거한다.
    private void forget(String cache, Set<String> ids) {
        synchronized (retainedResults) {
            var values = retainedResults.get(cache);
            if (values != null) {
                ids.forEach(values::remove);
                if (values.isEmpty())
                    retainedResults.remove(cache);
            }
        }
    }

    /** 소유한 번역 작업을 저장소에서 취소하고 결과 화면을 반환한다. 이미 성공한 작업은 유지하며, 취소가 확정된 경우 로컬 작업도 중단한다. */
    public ReaderSnapshot cancel(EpisodeKey key, long actorId, String jobId) {
        // actor·회차 소유권과 DB 취소 fence가 먼저 결정한다. 이미 완료된 성공은 유지한다.
        NovelRepository.Job existing = store.byId(key, jobId, actorId);
        SourceEpisode source = store.revision(key, existing.revision());
        NovelRepository.Job cancelled = store.cancel(key, jobId, actorId, source);
        if (cancelled.state().equals("CANCELLED")) {
            synchronized (retainedResults) {
                retainedResults.remove(cancelled.cacheKey());
            }
            FutureTask<Void> running = runningJobs.get(jobId);
            if (running != null)
                running.cancel(true);
        }
        return query.snapshot(key, source, cancelled, store.glossary(key, actorId).version());
    }

    // 원본 작업 권한으로 누락 청크를 처리한다. 전체 응답이 검증된 경우에만 저장소가 성공으로 확정할 수 있다.
    private void execute(NovelRepository.Job owner, SourceEpisode source, NovelRepository.Glossary glossary,
            TranslationPlanner.Plan plan, String traceId, long deadline, JobTelemetry telemetry) {
        // 이전 성공은 다시 보내지 않고 계획된 청크의 미완료 target만 실행한다.
        List<Future<Boolean>> pending = new ArrayList<>();
        var missing = source.segments()
                              .stream()
                              .filter(s
                                      -> !owner.results().containsKey(s.id())
                                              && !jp.co.translacat.novel.domain.SourceText.isBlank(s.plainJa()))
                              .toList();
        boolean providerVerified = true;
        try {
            for (var chunk : plan.chunks()) {
                var batch = chunk.targets().stream().filter(s -> !owner.results().containsKey(s.id())).toList();
                if (!batch.isEmpty())
                    pending.add(coordinators.submit(
                            ()
                                    -> translate(owner, batch, chunk, glossary, plan.effectiveC(),
                                            TranslationOptions.ResponseShape.valueOf(plan.responseShape()),
                                            TranslationOptions.ValidationPolicy.valueOf(plan.validationPolicy()),
                                            TranslationOptions.AnnotationPolicy.valueOf(plan.annotationPolicy()),
                                            traceId, deadline, telemetry)));
            }

            // 청크를 제출한 뒤 같은 회차 기한으로 합류한다. 한 청크라도 전체 검증을 통과하지 않으면 회차 전체를 성공으로 표시하지 않는다.
            for (Future<Boolean> future : pending) {
                if (remaining(deadline) <= 0)
                    throw new TimeoutException();
                if (!future.get(remaining(deadline), TimeUnit.MILLISECONDS))
                    providerVerified = false;
            }
        } catch (Exception exception) {
            providerVerified = false;
            // 전체 기한·실행 실패는 남은 작업을 취소하고 기존 성공을 보존한 채 실패를 합친다.
            pending.forEach(future -> future.cancel(true));
            Map<String, String> errors = new HashMap<>();
            missing.forEach(segment
                    -> errors.put(
                            segment.id(), remaining(deadline) <= 0 ? "JOB_DEADLINE_EXCEEDED" : "JOB_EXECUTION_FAILED"));
            store.merge(owner, Map.of(), errors, 0, 0);
            if (exception instanceof InterruptedException)
                Thread.currentThread().interrupt();
        } finally {
            // 마지막 상태 commit이 반환된 시점과 후속 계측 저장을 구분한다.
            long commitStarted = System.nanoTime();
            store.finish(owner, source, providerVerified);
            double commitMs = RequestTrace.elapsed(commitStarted);
            boolean durable = store.byCache(owner.cacheKey()).map(j -> j.state().equals("SUCCEEDED")).orElse(false);
            telemetry.completed(commitMs, durable);
        }
    }

    // 청크를 호출 예산과 기한 안에서 번역한다. 현재 소유권으로 전체 대상의 저장이 끝났을 때만 true를 반환한다.
    private boolean translate(NovelRepository.Job owner, List<SourceEpisode.Segment> batch,
            TranslationPlanner.Chunk chunk, NovelRepository.Glossary glossary, int concurrency,
            TranslationOptions.ResponseShape shape, TranslationOptions.ValidationPolicy validation,
            TranslationOptions.AnnotationPolicy annotation, String traceId, long deadline, JobTelemetry telemetry) {
        // 재시도는 청크당 최대 한 번이며 각 시도의 대기·실행·실패를 별도 계측한다.
        NovelProblem failure = new NovelProblem("JOB_DEADLINE_EXCEEDED", 504);
        var progressivePublished = new java.util.concurrent.atomic.AtomicBoolean();
        for (int attempt = 0; attempt < 2; attempt++) {
            if (remaining(deadline) < 100 || Thread.currentThread().isInterrupted())
                break;

            String callId = owner.id() + ":" + chunk.index() + ":" + attempt;
            AtomicLong queuedMs = new AtomicLong(-1);
            Map<String, Object> span = new LinkedHashMap<>();
            span.put("callId", callId);
            span.put("attempt", attempt);
            span.put("providerTtftMs", null);
            long attemptStarted = System.nanoTime();
            Future<NovelPorts.Translation> call = null;
            try {
                // 회차별·전체 슬롯을 얻은 뒤 DB fence와 호출 예산을 재검사하고 외부 실행한다.
                call = scheduler.submit(owner.id(), concurrency, deadline, queuedMs::set, () -> {
                    requireCurrentPolicy(owner);
                    if (!store.reserveCall(owner)) {
                        boolean exhausted =
                                store.byCache(owner.cacheKey()).map(job -> job.providerCalls() >= 256).orElse(false);
                        throw new NovelProblem(exhausted ? "JOB_CALL_BUDGET_EXHAUSTED" : "JOB_LEASE_LOST", 409);
                    }

                    var context = chunk.context().stream().map(SourceEpisode.Segment::plainJa).toList();
                    if (!ai.progressiveAEnabled())
                        return ai.translate(traceId, callId, batch, context, glossary.terms(),
                                Math.min(300_000, remaining(deadline)), shape, validation, annotation);
                    return ai.translateProgressive(traceId, callId, batch, context, glossary.terms(),
                            Math.min(300_000, remaining(deadline)), shape, validation, annotation, (segment, text) -> {
                                // 각 구간을 검증하고 정책을 재확인한 뒤에만 부분 저장한다.
                                TranslationContentGuard.validate(
                                        List.of(segment), Map.of(segment.id(), text), validation);
                                requireCurrentPolicy(owner);
                                if (remaining(deadline) <= 0 || Thread.currentThread().isInterrupted()) {
                                    throw new NovelProblem("JOB_LEASE_LOST", 409);
                                }

                                remember(owner.cacheKey(), Map.of(segment.id(), text));
                                try {
                                    if (!store.merge(owner, Map.of(segment.id(), text), Map.of(), 0, 0)) {
                                        forget(owner.cacheKey(), Set.of(segment.id()));
                                        throw new NovelProblem("JOB_LEASE_LOST", 409);
                                    }

                                    forget(owner.cacheKey(), Set.of(segment.id()));
                                } catch (org.springframework.dao.DataAccessException failedCommit) {
                                    // 완전히 검증된 결과는 제한된 메모리에 보존하고 다음 문장 수신을 계속한다.
                                }
                                span.putIfAbsent("novelFirstSentenceMs", RequestTrace.elapsed(attemptStarted));
                                progressivePublished.set(true);
                            }, (segment, code) -> store.merge(owner, Map.of(), Map.of(segment.id(), code), 0, 0));
                });
                NovelPorts.Translation translated = call.get(Math.max(1, remaining(deadline)), TimeUnit.MILLISECONDS);

                // 최소 정보 검증과 남은 기한 검사 후 현재 lease 소유자의 결과만 저장한다.
                TranslationContentGuard.validate(ai.progressiveAEnabled()
                                ? batch.stream().filter(s -> translated.items().containsKey(s.id())).toList()
                                : batch,
                        translated.items(), validation);
                span.putAll(translated.timings());
                span.put("inputTokens", translated.inputTokens());
                span.put("outputTokens", translated.outputTokens());
                if (remaining(deadline) <= 0 || Thread.currentThread().isInterrupted())
                    throw new NovelProblem("JOB_DEADLINE_EXCEEDED", 504);

                long commitStarted = System.nanoTime();
                requireCurrentPolicy(owner);
                boolean accepted = store.merge(
                        owner, translated.items(), Map.of(), translated.inputTokens(), translated.outputTokens());
                if (accepted)
                    forget(owner.cacheKey(), translated.items().keySet());
                double commitMs = RequestTrace.elapsed(commitStarted);
                span.put("status", accepted ? "SUCCEEDED" : "FENCED");
                telemetry.chunkCommitted(chunk.index(), commitMs, accepted);
                return accepted && translated.items().size() == batch.size();
            } catch (Exception exception) {
                // 안전한 오류 코드로 정규화한다. 거절·비재시도 오류·기한 부족은 즉시 끝낸다.
                Throwable cause = exception instanceof ExecutionException ? exception.getCause() : exception;
                failure = cause instanceof NovelProblem problem ? problem
                        : cause instanceof TimeoutException     ? new NovelProblem("JOB_DEADLINE_EXCEEDED", 504)
                        : cause instanceof InterruptedException ? new NovelProblem("JOB_INTERRUPTED", 503)
                                                                : new NovelProblem("AI_EXECUTION_FAILED", 502);
                span.put("status", "FAILED");
                span.put("errorCode", failure.code());
                span.put("retryAfterMs", failure.retryAfterMillis());
                if (call != null && !call.isDone())
                    call.cancel(true);
                if (cause instanceof InterruptedException)
                    Thread.currentThread().interrupt();
                long wait = Math.max(50, failure.retryAfterMillis());
                if (ai.progressiveAEnabled()
                        || progressivePublished.get()
                        || !failure.retryable()
                        || attempt == 1
                        || failure.code().contains("REFUS")
                        || remaining(deadline) <= wait + 500)
                    break;

                try {
                    Thread.sleep(wait);
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    failure = new NovelProblem("JOB_INTERRUPTED", 503);
                    break;
                }
            } finally {
                // 슬롯 거절과 실제 dispatch를 구분하며 관측하지 않은 첫 토큰 값은 만들지 않는다.
                span.put("dispatched", queuedMs.get() >= 0);
                span.put("novelQueueMs", queuedMs.get() >= 0 ? queuedMs.get() : RequestTrace.elapsed(attemptStarted));
                span.put("attemptElapsedMs", RequestTrace.elapsed(attemptStarted));
                telemetry.attempt(chunk.index(), span);
            }
        }
        // 종료된 실패도 같은 lease/fence 조건으로 합쳐 취소 후 늦은 저장을 막는다.
        Map<String, String> errors = new HashMap<>();
        String code = failure.code();
        var retained = retained(owner.cacheKey());
        batch.forEach(segment
                -> errors.put(segment.id(), retained.containsKey(segment.id()) ? "DB_PERSISTENCE_FAILED" : code));
        store.merge(owner, Map.of(), errors, 0, 0);
        return false;
    }

    // 단조 시계의 마감까지 남은 밀리초를 반환한다. 마감이 지나면 0으로 정규화한다.
    private long remaining(long deadline) {
        return Math.max(0, TimeUnit.NANOSECONDS.toMillis(deadline - System.nanoTime()));
    }

    // 소유권이 참조한 원문과 현재 사용자 용어집으로 정책 키를 다시 계산한다. 달라진 작업의 요청 또는 저장을 거부한다.
    private void requireCurrentPolicy(NovelRepository.Job owner) {
        String[] parts = owner.sourceKey().split(":", -1);
        var key = new EpisodeKey(parts[0], parts[1], parts[2]);
        var source = query.requireCurrentRevision(key, owner.revision());
        if (!query.cacheKey(key, source, owner.actorId(), store.glossary(key, owner.actorId()).version())
                        .equals(owner.cacheKey()))
            throw new NovelProblem("TRANSLATION_POLICY_CHANGED", 409);
    }

    /** 대기 중인 코디네이터를 종료한다. 생성자에서 전용으로 만든 AI 스케줄러만 함께 닫는다. */
    @PreDestroy
    public void close() {
        coordinators.shutdownNow();
        if (ownsScheduler)
            scheduler.close();
    }
}
