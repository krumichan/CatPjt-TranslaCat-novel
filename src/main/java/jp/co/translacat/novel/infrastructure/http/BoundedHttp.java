package jp.co.translacat.novel.infrastructure.http;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.ByteBuffer;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Flow;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

public final class BoundedHttp {
    private BoundedHttp() {
    }

    /**
     * 전달받은 기한 안에 전체 응답을 읽고 본문을 지정된 바이트 수로 제한한다.
     * 기한이나 응답 읽기 오류는 IOException 계열로 전달한다. 호출이 중단되거나 기한을 넘기면 진행 중인 전송을 취소한다.
     */
    public static HttpResponse<byte[]> send(HttpClient client, HttpRequest request, int maxBytes, long remainingMillis)
            throws IOException, InterruptedException {
        // 전체 body 완료까지 같은 deadline을 사용하고 실패 시 실제 전송 future를 취소한다.
        var pending = client.sendAsync(request, ignored -> new Subscriber(maxBytes));
        try {
            return pending.get(remainingMillis, TimeUnit.MILLISECONDS);
        } catch (TimeoutException exception) {
            throw new java.net.http.HttpTimeoutException("RESPONSE_BODY_DEADLINE");
        } catch (ExecutionException exception) {
            if (exception.getCause() instanceof IOException io) {
                throw io;
            }
            throw new IOException("HTTP_RESPONSE_FAILED");
        } finally {
            // 완료되지 않은 요청만 취소해 호출자가 떠난 후에도 소켓 읽기가 계속되는 상황을 막는다.
            if (!pending.isDone()) {
                pending.cancel(true);
            }
        }
    }

    private static final class Subscriber implements HttpResponse.BodySubscriber<byte[]> {
        private final int maxBytes;
        private final ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        private final CompletableFuture<byte[]> result = new CompletableFuture<>();
        private Flow.Subscription subscription;

        private Subscriber(int maxBytes) {
            this.maxBytes = maxBytes;
        }

        /** 헤더 후속 단계에서 기다릴 본문 결과를 제공한다. */
        @Override
        public CompletionStage<byte[]> getBody() {
            return result;
        }

        /** 먼저 구독을 저장하고 필요한 본문 묶음을 한 번에 하나씩 요청한다. */
        @Override
        public void onSubscribe(Flow.Subscription value) {
            subscription = value;
            value.request(1);
        }

        /** 이번 묶음의 바이트를 누적한다. 한도를 넘길 버퍼를 복사하기 전에 전송을 취소하고 결과를 실패로 완료한다. */
        @Override
        public void onNext(List<ByteBuffer> buffers) {
            for (ByteBuffer buffer : buffers) {
                if (buffer.remaining() > maxBytes - bytes.size()) {
                    subscription.cancel();
                    result.completeExceptionally(new IOException("HTTP_RESPONSE_TOO_LARGE"));
                    return;
                }
                byte[] chunk = new byte[buffer.remaining()];
                buffer.get(chunk);
                bytes.writeBytes(chunk);
            }

            // 이번 묶음을 모두 수용한 뒤에만 다음 묶음을 요청한다.
            subscription.request(1);
        }

        /** 전송 오류를 본문 결과를 기다리는 호출자에게 전달한다. */
        @Override
        public void onError(Throwable error) {
            result.completeExceptionally(error);
        }

        /** 응답이 완료된 뒤 누적된 본문을 돌려준다. */
        @Override
        public void onComplete() {
            result.complete(bytes.toByteArray());
        }
    }
}
