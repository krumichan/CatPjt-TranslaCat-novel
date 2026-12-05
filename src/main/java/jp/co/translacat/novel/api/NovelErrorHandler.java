package jp.co.translacat.novel.api;

import jp.co.translacat.novel.domain.NovelProblem;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;

import java.util.Map;

@RestControllerAdvice
public class NovelErrorHandler {
    @ExceptionHandler(NovelProblem.class)
    public ResponseEntity<Map<String, Object>> problem(NovelProblem problem) {
        return ResponseEntity.status(problem.status())
                .body(Map.of("code", problem.code(), "retryable", problem.retryable(), "retryAfterMilliseconds",
                        problem.retryAfterMillis()));
    }

    @ExceptionHandler({org.springframework.http.converter.HttpMessageNotReadableException.class,
            org.springframework.web.method.annotation.MethodArgumentTypeMismatchException.class})
    public ResponseEntity<Map<String, Object>> malformed(Exception ignored) {
        return ResponseEntity.badRequest().body(Map.of("code", "REQUEST_INVALID", "retryable", false));
    }
}
