package jp.co.translacat.novel.application;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.UUID;

/** 현재 HTTP 요청의 단조 시계 계측. 본문·인증 키·사용자 데이터는 기록하지 않는다. */
public final class RequestTrace {
    private static final ThreadLocal<RequestTrace> CURRENT = new ThreadLocal<>();
    private final String id;
    private final long started = System.nanoTime();
    private final Map<String, Object> values = new LinkedHashMap<>();

    // 호출자가 확정한 ID와 단조 시계 기준 시작 시간으로 요청 계측을 초기화한다.
    private RequestTrace(String id) {
        this.id = id;
        values.put("sourceFetchIncluded", false);
    }

    /**
     * 제공된 UUID 계열 추적 ID 또는 생성한 UUID를 현재 스레드에 연결한다. 잘못된 추적 값은 400을 반환한다.
     * 같은 스레드가 다음 요청에 사용될 수 있으므로 요청 종료 시 호출자가 clear를 실행한다.
     */
    public static RequestTrace begin(String supplied) {
        String id = supplied == null || supplied.isBlank() ? UUID.randomUUID().toString() : supplied;
        if (id.length() > 64
                || !id.matches("[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}")) {
            throw new jp.co.translacat.novel.domain.NovelProblem("TRACE_ID_INVALID", 400);
        }

        // 유효성 검증이 끝난 ID만 현재 요청 상태에 연결한다.
        RequestTrace trace = new RequestTrace(id);
        CURRENT.set(trace);
        return trace;
    }

    /** 현재 스레드에 연결된 추적 정보가 있으면 반환한다. */
    public static RequestTrace current() {
        return CURRENT.get();
    }

    /** 요청 추적 ID를 반환하거나, 현재 요청이 없으면 저장하지 않는 새 UUID를 반환한다. */
    public static String idOrNew() {
        return current() == null ? UUID.randomUUID().toString() : current().id;
    }

    /** 현재 스레드에서 사용한 추적 정보를 제거한다. */
    public static void clear() {
        CURRENT.remove();
    }
    public String id() {
        return id;
    }

    /** 전달받은 단조 시계 값부터 지난 시간을 밀리초로 돌려준다. */
    public static double elapsed(long start) {
        return Math.max(0, (System.nanoTime() - start) / 1_000_000.0);
    }

    /** 현재 요청이 있을 때만 이름으로 지정한 구역의 경과 시간을 더한다. */
    public static void duration(String name, long start) {
        if (current() != null)
            current().add(name, elapsed(start));
    }
    public void add(String name, double millis) {
        values.merge(name, millis, (a, b) -> ((Number) a).doubleValue() + ((Number) b).doubleValue());
    }

    /** 현재 요청에서 원문 가져오기를 시작했음을 계측 정보에 표시한다. */
    public static void fetchedSource() {
        if (current() != null)
            current().values.put("sourceFetchIncluded", true);
    }

    /** 현재 요청의 관측 기록을 복사한다. 응답 전달과 공급자의 첫 토큰 시점은 null로 유지한다. */
    public Map<String, Object> snapshot() {
        var copy = new LinkedHashMap<>(values);
        copy.put("novelResponseAssemblyMs", elapsed(started));
        // 응답 직렬화/네트워크/브라우저 전달과 Provider 첫 토큰은 여기서 관측하지 않는다.
        copy.put("deliveryMs", null);
        copy.put("providerTtftMs", null);
        return copy;
    }
}
