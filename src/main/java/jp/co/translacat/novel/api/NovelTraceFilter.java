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
    @Override
    protected void doFilterInternal(HttpServletRequest request, HttpServletResponse response, FilterChain chain)
            throws ServletException, IOException {
        try {
            var trace = RequestTrace.begin(request.getHeader("X-Novel-Trace-Id"));
            response.setHeader("X-Novel-Trace-Id", trace.id());
            chain.doFilter(request, response);
        } catch (NovelProblem problem) {
            response.setStatus(problem.status());
            response.setContentType("application/json");
            json.writeValue(response.getOutputStream(), Map.of("code", problem.code(), "retryable", false));
        } finally {
            RequestTrace.clear();
        }
    }
}
