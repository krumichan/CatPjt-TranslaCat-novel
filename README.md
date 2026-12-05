# TranslaCat Novel

장르·카탈로그, 회차 원문과 번역, 사전, 낭독 캐시 및 발행을 소설 전용 서비스가 관리합니다. 24kbps Opus와 개인 WAV는 별도 공급자 어댑터를 통해 생성하며 원문 수집, 번역, TTS와 저장소 경계를 교체할 수 있습니다.

- 기술 스택 Go · Gin · MySQL · S3 호환 객체 저장소

## 로컬 실행

```sh
go test -mod=readonly ./...
go build -mod=readonly -o novel ./cmd/novel
NOVEL_NATIVE_ENABLED=true ./novel
```

`native/migrations/`를 소설 전용 DB에 순서대로 적용합니다. `NOVEL_DATABASE_DSN`, `NOVEL_INTERNAL_JWT_SECRET_BASE64`, `NOVEL_SHARED_TTS_URL` 및 소설 전용 자격을 설정합니다. 운영 객체 저장소는 `NOVEL_NATIVE_S3_*`를 사용하고 로컬 파일 저장소는 `NOVEL_NATIVE_OBJECT_DIR`로 선택합니다. 개발·검증에는 합성 데이터와 전용 자격을 사용합니다.

## 검증 상태

맥미니에서 카탈로그, 루비와 회차, Opus·WAV, S3 호환 저장, 탈퇴 및 객체 복원을 확인했습니다. 도쿄 운영 이전은 Linux amd64 12GB와 실제 공급자·저장소 검증을 통과한 뒤 진행합니다.

[TranslaCat 공통 문서](https://github.com/KrumiChan/CatPjt-TranslaCat-docs)

## 이전 Java 실험체

Java 21 / Spring Boot 3.5.7 소설 reader 서비스다. 기존 BE의 고정 Gradle wrapper와 이미 사용하던 web/JDBC/JJWT/Jsoup/H2 의존성을 재사용한다.

```powershell
.\gradlew.bat --offline test bootJar --no-daemon
java -jar build/libs/translacat-novel-0.0.1-SNAPSHOT.jar
```

기본 주소는 `127.0.0.1:8093`, DB는 `./data/novel`의 별도 H2 파일이다. `NOVEL_INTERNAL_JWT_SECRET_BASE64`가 없으면 내부 API는 503으로 닫힌다. AI 실행은 `NOVEL_AI_ENABLED=false`가 기본값이며, 명시적으로 켜고 `NOVEL_AI_BASE_URL`, 전용 `NOVEL_AI_API_KEY`, 실제 모델 정체성을 설정해야 한다. OpenAI 키는 이 서비스에 주입하지 않는다.

N1 품질 검증 정책은 표준 Spring profile `novel-quality-n1`으로 명시 선택한다. 예를 들어 실행 인자 `--spring.profiles.active=novel-quality-n1`은 N1/C1, Sol 6.1 low와 버전이 고정된 Novel 계획·응답 검증 설정을 함께 불러온다. 이 profile은 AI 실행을 켜거나 인증·DB·원문 TTL 설정, FE reader 활성화를 변경하지 않는다. 정책 선택은 최종 품질 채택 또는 배포 승인이 아니며, 현재 새 원문 최종 검증을 기다리는 상태다. 기존 `QUALITY_LENGTH_V1`은 실제 검증에서 인명·높임 일관성 문제로 채택이 거부된 실험 기능으로 보존한다. 자세한 범위와 근거는 중앙 `quality-policy-and-measurement.md`를 따른다.

N1 품질 검증 정책은 표준 Spring profile `novel-quality-n1`으로 명시 선택한다. 예를 들어 실행 인자 `--spring.profiles.active=novel-quality-n1`은 N1/C1, Sol 6.1 low와 버전이 고정된 Novel 계획·응답 검증 설정을 함께 불러온다. AI 실행·인증·DB·원문 TTL과 FE reader 활성화는 이 profile이 켜지지 않는다. 정책 선택은 최종 품질 채택 또는 배포 승인이 아니며, 현재 새 원문 최종 검증을 기다리는 상태다. 기존 `QUALITY_LENGTH_V1`은 실제 검증에서 인명·높임 일관성 문제로 채택이 거부된 실험 기능으로 보존한다. 자세한 범위와 근거는 중앙 `quality-policy-and-measurement.md`를 따른다.

설계·계약·설정·데이터 보존·미완료 범위는 중앙 문서 `C:/workspace/project-cat/CatPjt-TranslaCat-docs/repositories/novel/docs/architecture-and-local-validation.md`에 있다. 현재 배포 구성에 연결하지 않았고, 기존 BE 카탈로그/검색/랭킹/사전 및 기존 소설 DB의 운영 이행을 완료했다는 뜻이 아니다.
