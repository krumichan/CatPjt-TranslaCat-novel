package jp.co.translacat.novel.api;

import com.fasterxml.jackson.databind.ObjectMapper;
import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import jp.co.translacat.novel.application.RequestTrace;
import jp.co.translacat.novel.domain.NovelProblem;
import org.springframework.core.Ordered;
import org.springframework.core.annotation.Order;
import org.springframework.stereotype.Component;
import org.springframework.web.filter.OncePerRequestFilter;
import java.io.IOException;
import java.util.Map;

@Component
@Order(Ordered.HIGHEST_PRECEDENCE)
public class NovelTraceFilter extends OncePerRequestFilter {
    private final ObjectMapper json;
    public NovelTraceFilter(ObjectMapper json) {
        this.json = json;
    }

    /** 요청에 유효한 추적 ID를 연결하고 응답 헤더로 돌려준다. 체인이 끝나면 작업 스레드에 남은 추적 상태를 정리한다. */
    @Override
    protected void doFilterInternal(HttpServletRequest request, HttpServletResponse response, FilterChain chain)
            throws ServletException, IOException {
        try {
            // 후속 필터나 컨트롤러가 시작되기 전에 ID를 검증하고, 실패한 요청은 알려진 오류 형식으로 응답한다.
            var trace = RequestTrace.begin(request.getHeader("X-Novel-Trace-Id"));
            response.setHeader("X-Novel-Trace-Id", trace.id());
            chain.doFilter(request, response);
        } catch (NovelProblem problem) {
            response.setStatus(problem.status());
            response.setContentType("application/json");
            json.writeValue(response.getOutputStream(), Map.of("code", problem.code(), "retryable", false));
        } finally {
            // 오류 응답과 정상 응답 모두 동일 스레드의 다음 요청에 이전 상태를 남기지 않는다.
            RequestTrace.clear();
        }
    }
}
