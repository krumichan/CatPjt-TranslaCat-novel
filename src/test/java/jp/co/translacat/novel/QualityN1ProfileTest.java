package jp.co.translacat.novel;

import com.fasterxml.jackson.databind.ObjectMapper;
import jp.co.translacat.novel.application.NovelExecutionSettings;
import jp.co.translacat.novel.domain.*;
import jp.co.translacat.novel.infrastructure.ai.NovelAiProfile;
import jp.co.translacat.novel.infrastructure.ai.OpenAiExecutionAdapter;
import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.ConfigDataApplicationContextInitializer;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Import;

import java.util.List;

import static org.assertj.core.api.Assertions.*;

class QualityN1ProfileTest {
    private static final String IDENTITY = "gpt-6.1-sol|sol-6.1-low-v1|2026-10-04.1|low|32768|default";
    private static final String FINGERPRINT = "3fae80d8b6d0f296ab5ea320a7fb79f539c95e11b5a306b48a7fcc29c4f8bb27";

    // 제품의 프로필 바인딩을 시험할 Spring 컨텍스트를 만든다. 작업자 설정과 키가 영향을 주지 않게 한다.
    private ApplicationContextRunner runner() {
        // 준비: 실제 Spring 설정 파일을 읽되 작업자 환경의 키나 외부 설정은 가져오지 않는다.
        return new ApplicationContextRunner()
                .withInitializer(context -> {
                    // 설정 파일을 불러오기 전에 프로세스 환경과 시스템 속성을 제거해 결과가 실행 호스트에 따라 달라지지 않게 한다.
                    context.getEnvironment().getPropertySources().remove("systemEnvironment");
                    context.getEnvironment().getPropertySources().remove("systemProperties");
                    new ConfigDataApplicationContextInitializer().initialize(context);
                })
                .withUserConfiguration(ProfileBeans.class);
    }

    // 제품 N1 프로필을 활성화해 고정 실행 지문·번역 정책과 한 청크 계획이 원문 길이와 관계없이 적용되는지 확인한다.
    @Test
    void namedProfileBindsRealAiIdentityPlannerAndExistingFixedFingerprint() {
        runner().withPropertyValues("spring.profiles.active=novel-quality-n1").run(context -> {
            assertThat(context).hasNotFailed();
            var ai = context.getBean(OpenAiExecutionAdapter.class);
            var settings = context.getBean(NovelExecutionSettings.class);
            var options = settings.options(ai);

            // 검증: CLI 별도 정책 값 없이 제품 profile만으로 기존 N1 실행 계약을 선택한다.
            assertThat(ai.executionIdentity()).isEqualTo(IDENTITY);
            assertThat(options.fingerprint()).isEqualTo(FINGERPRINT);
            assertThat(options.lengthPolicy()).isEqualTo(TranslationOptions.LengthPolicy.FIXED);
            assertThat(options.strategy()).isEqualTo(TranslationOptions.Strategy.SEMANTIC);
            assertThat(options.context()).isEqualTo(TranslationOptions.Context.CONTIGUOUS_WIDE_V2);
            assertThat(options.responseShape()).isEqualTo(TranslationOptions.ResponseShape.KEYED_V4);
            assertThat(options.validationPolicy())
                    .isEqualTo(TranslationOptions.ValidationPolicy.MINIMUM_LETTER_DIGIT_V2);
            assertThat(options.annotationPolicy()).isEqualTo(TranslationOptions.AnnotationPolicy.SOURCE_RUBY_V1);
            assertThat(options.segmentationPolicy()).isEqualTo(SentenceSegmenter.Policy.LEGACY_V1);
            assertThat(context.getEnvironment().getProperty("novel.translation.deadline-millis", Long.class))
                    .isEqualTo(300000L);
            assertThat(context.getEnvironment().getProperty("novel.ai.global-concurrency", Integer.class))
                    .isEqualTo(10);

            // 먼저 프로필 바인딩을 확인했으므로 두 길이의 원문을 같은 계획기에 넣어 지문과 원문 ID가 유지되는지 비교한다.
            for (int repetitions : List.of(10, 350)) {
                var source = new SentenceSegmenter().segment(new EpisodeKey("syosyetu", "n2604qf", "1"), "設定検証",
                        List.of("朝の川沿いを歩きながら、猫の足音に耳を澄ませた。".repeat(repetitions)), null, null);
                var before = source.segments();
                var plan = new TranslationPlanner().plan(source, options);
                assertThat(plan.requestedN()).isEqualTo(1);
                assertThat(plan.requestedC()).isEqualTo(1);
                assertThat(plan.actualN()).isEqualTo(1);
                assertThat(plan.effectiveC()).isEqualTo(1);
                assertThat(plan.policyFingerprint()).isEqualTo(FINGERPRINT);
                assertThat(plan.chunks().getFirst().targets()).containsExactlyElementsOf(before);
                assertThat(source.segments()).isEqualTo(before);
            }
        });
    }

    // N1 정책만 선택하면 모델 실행을 켜거나 키, 데이터베이스와 원문 보존 시간을 바꾸지 않는지 확인한다.
    @Test
    void optingIntoPolicyDoesNotEnablePaidCallsOrReplaceSecretsDatabaseAndSourceTtl() {
        runner().withPropertyValues("spring.profiles.active=novel-quality-n1").run(context -> {
            var environment = context.getEnvironment();
            assertThat(environment.getProperty("novel.ai.enabled", Boolean.class)).isFalse();
            assertThat(environment.getProperty("novel.ai.api-key")).isEmpty();
            assertThat(environment.getProperty("novel.internal.secret-base64")).isEmpty();
            assertThat(environment.getProperty("spring.datasource.url"))
                    .isEqualTo("jdbc:h2:file:./data/novel;DB_CLOSE_ON_EXIT=FALSE");
            assertThat(environment.getProperty("novel.source.ttl-seconds", Integer.class)).isEqualTo(600);

            // 비활성 값이 바인딩됐는지 먼저 확인한 뒤 실제 어댑터 호출도 외부 전송 전에 거부되는지 검증한다.
            var source = new SentenceSegmenter().segment(
                    new EpisodeKey("syosyetu", "n2604qf", "1"), "題", List.of("猫が歩いた。"), null, null);
            assertThatThrownBy(()
                                       -> context.getBean(OpenAiExecutionAdapter.class)
                                               .translate("disabled-test", source.segments(), List.of(), 1000))
                    .hasMessage("AI_EXECUTION_NOT_CONFIGURED");
        });
    }

    // 프로필을 지정하지 않은 제품 설정이 기본 모델, 기한, 지문과 비활성 모델 실행 상태를 유지하는지 확인한다.
    @Test
    void defaultConfigurationKeepsLegacyPolicyAndCacheIdentity() {
        runner().run(context -> {
            assertThat(context).hasNotFailed();
            var ai = context.getBean(OpenAiExecutionAdapter.class);
            var options = context.getBean(NovelExecutionSettings.class).options(ai);
            assertThat(ai.model()).isEqualTo("gpt-5.6-luna");
            assertThat(ai.maxOutputTokens()).isEqualTo(8192);
            assertThat(context.getBean(NovelAiProfile.class).id()).isEmpty();

            // 모델과 프로필을 확인한 뒤 그 실행 식별자로 기준 옵션을 만들어 캐시 지문까지 비교한다.
            assertThat(options).isEqualTo(TranslationOptions.baseline(ai.executionIdentity()));
            assertThat(options.fingerprint())
                    .isEqualTo(TranslationOptions.baseline(ai.executionIdentity()).fingerprint());
            assertThat(context.getEnvironment().getProperty("novel.translation.deadline-millis", Long.class))
                    .isEqualTo(90000L);
            assertThat(context.getEnvironment().getProperty("novel.ai.enabled", Boolean.class)).isFalse();
        });
    }

    @Configuration(proxyBeanMethods = false)
    @Import({NovelExecutionSettings.class, NovelAiProfile.class, OpenAiExecutionAdapter.class})
    static class ProfileBeans {
        // 실제 실행 어댑터 설정을 만들 때 사용하는 JSON 매퍼를 제공한다.
        @Bean
        ObjectMapper objectMapper() {
            return new ObjectMapper();
        }
    }
}
