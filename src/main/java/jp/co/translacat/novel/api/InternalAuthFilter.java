package jp.co.translacat.novel.api;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.jsonwebtoken.Claims;
import io.jsonwebtoken.Jwts;
import io.jsonwebtoken.security.Keys;
import jakarta.servlet.FilterChain;
import jakarta.servlet.ReadListener;
import jakarta.servlet.ServletException;
import jakarta.servlet.ServletInputStream;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletRequestWrapper;
import jakarta.servlet.http.HttpServletResponse;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;
import org.springframework.web.filter.OncePerRequestFilter;

import javax.crypto.SecretKey;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.util.Base64;
import java.util.Date;
import java.util.List;
import java.util.Map;

@Component
public class InternalAuthFilter extends OncePerRequestFilter {
    private final ObjectMapper json;
    private final SecretKey key;

    public InternalAuthFilter(ObjectMapper json, @Value("${novel.internal.secret-base64:}") String encodedKey) {
        this.json = json;
        if (encodedKey.isBlank()) {
            this.key = null;
        } else {
            byte[] bytes = Base64.getDecoder().decode(encodedKey);
            if (bytes.length < 32 || bytes.length > 128) {
                throw new IllegalArgumentException("NOVEL_JWT_KEY_INVALID");
            }
            this.key = Keys.hmacShaKeyFor(bytes);
        }
    }

    @Override
    protected void doFilterInternal(HttpServletRequest request, HttpServletResponse response, FilterChain chain)
            throws ServletException, IOException {
        // 인증되지 않은 actor/role 필드는 사용하지 않는다. 전용 BE 서명만 신뢰한다.
        if (!request.getRequestURI().startsWith("/internal/v1/novel/")) {
            deny(response, 404, "ROUTE_NOT_FOUND");
            return;
        }
        if (key == null) {
            deny(response, 503, "INTERNAL_AUTH_NOT_CONFIGURED");
            return;
        }
        String authorization = request.getHeader("Authorization");
        long authStarted = System.nanoTime();
        try {
            if (authorization == null || !authorization.startsWith("Bearer ") || authorization.length() > 8192) {
                throw new IllegalArgumentException();
            }
            var signed = Jwts.parser()
                                 .verifyWith(key)
                                 .requireIssuer("translacat-be")
                                 .requireAudience("translacat-novel")
                                 .build()
                                 .parseSignedClaims(authorization.substring(7));
            Claims claims = signed.getPayload();
            Date issued = claims.getIssuedAt();
            Date expires = claims.getExpiration();
            long actor = Long.parseLong(claims.getSubject());
            if (!"HS256".equals(signed.getHeader().getAlgorithm()) || actor <= 0
                    || !"translacat-be".equals(claims.get("service"))
                    || !"novel-internal".equals(claims.get("tokenUse")) || issued == null || expires == null
                    || expires.getTime() - issued.getTime() > 300_000 || expires.before(issued)
                    || issued.getTime() > System.currentTimeMillis() + 5000) {
                throw new IllegalArgumentException();
            }
            if (!(claims.get("roles") instanceof List<?> roles) || !roles.contains("ADMIN")) {
                deny(response, 403, "NOVEL_ADMIN_REQUIRED");
                return;
            }
            request.setAttribute("novel.actorId", actor);
        } catch (RuntimeException exception) {
            deny(response, 401, "INTERNAL_AUTH_INVALID");
            return;
        } finally {
            jp.co.translacat.novel.application.RequestTrace.duration("authMs", authStarted);
        }

        // chunked 요청에도 상한을 적용한다. 인증 성공 전에는 큰 본문을 읽지 않는다.
        if (request.getMethod().equals("POST")) {
            byte[] bytes = request.getInputStream().readNBytes(350_001);
            if (bytes.length > 350_000) {
                deny(response, 413, "REQUEST_TOO_LARGE");
                return;
            }
            HttpServletRequest wrapped = new HttpServletRequestWrapper(request) {
                @Override
                public ServletInputStream getInputStream() {
                    ByteArrayInputStream input = new ByteArrayInputStream(bytes);
                    return new ServletInputStream() {
                        @Override
                        public int read() {
                            return input.read();
                        }
                        @Override
                        public boolean isFinished() {
                            return input.available() == 0;
                        }
                        @Override
                        public boolean isReady() {
                            return true;
                        }
                        @Override
                        public void setReadListener(ReadListener listener) {
                            throw new UnsupportedOperationException("ASYNC_REQUEST_BODY_NOT_SUPPORTED");
                        }
                    };
                }
            };
            chain.doFilter(wrapped, response);
        } else {
            chain.doFilter(request, response);
        }
    }

    private void deny(HttpServletResponse response, int status, String code) throws IOException {
        response.setStatus(status);
        response.setContentType("application/json");
        json.writeValue(response.getOutputStream(), Map.of("code", code, "retryable", false));
    }
}
