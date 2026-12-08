# skykit-go

SKY LAB'ın Go servislerinin (core-backend, skymail-backend, skynotify-backend) ortak paketleri: birden çok serviste aynı yazılmış, iş kuralı taşımayan altyapı kodu tek yerde. Servisler kopya tutmak yerine modülü sürümle çeker.

Ekosistemin geneli (bağlam sözlüğü `CONTEXT.md`, mimari kararlar `docs/adr/`) [skylab-kulubu/e-skylab](https://github.com/skylab-kulubu/e-skylab) deposundadır.

> **English.** Shared Go packages of SKY LAB's services: one module, several packages, released with SemVer tags through the Go module proxy (`go get github.com/skylab-kulubu/skykit-go@v0.5.0`). Packages: `problem` (RFC 9457 problem details and application errors), `health` (readiness), `outboxmetrics` (the `skylab_outbox_*` Prometheus families), `events` (the RabbitMQ consumer of Integration events, the confirmed publisher, delayed retries, TLS, the `skylab_events_*` families, W3C Trace Context through CloudEvents' `traceparent`), `events/outbox` (the transactional outbox and its confirmed relay), `obs` (OpenTelemetry tracing from the standard `OTEL_*` variables, exporter off without an endpoint; JSON `log/slog` lines with `request_id`, `trace_id`, `span_id`; the `X-Request-Id` rule; a Fiber v3 middleware with the access line and `http_server_request_duration_seconds`; an outgoing `http.RoundTripper`; Go runtime and process metrics; its own module `obs/zerologobs`, the same lines from zerolog), `testkit/postgres` and `testkit/rabbitmq` (a disposable PostgreSQL and RabbitMQ for tests), and the module `pgmigrate` (golang-migrate at startup under an advisory lock; an older build starts on a newer schema without migrating, for rollbacks). `v0.x`: the API may still change between minor versions. MIT licensed.

## Paketler

| Paket | Ne yapar | Bugün kopyası olan |
|---|---|---|
| [`problem`](problem) | RFC 9457 hata gövdesi (`application/problem+json`): `Problem` yazar ve okur (Fiber `Send`, net/http `Write`); servisin döndürdüğü `Error` (kod, ileti, parametre, `Retry-After`) ve ortak `server.*` hata kataloğu. `instance` isteğin yolu, sorgusuz. | skymail, skynotify `internal/apperrors`; core `internal/handlers/problem.go` |
| [`health`](health) | Hazırlık (`Readiness`): görev kapanmıyor ve kendi veritabanı cevap veriyor mu; tek ping'i bütün çağıranlar paylaşır, cevap 1 sn yeniden kullanılır, kapanışta `Drain`. `skylab_readiness_database_failures_total`. | core, skymail, skynotify `internal/health` |
| [`outboxmetrics`](outboxmetrics) | Giden kutularının ortak ölçüleri: `skylab_outbox_pending`, `_oldest_pending_seconds`, `_given_up_total`, `_read_errors_total`, `_last_read_timestamp_seconds`. Vazgeçme sayacı (`Counters`), veritabanından okunan birikim (`Gauges`), tablo başına tek sorgu (`Query`, `PostgresReader`). İsteğe bağlı `kind` etiketi. | core `internal/outbox`; skymail `internal/notices/metrics.go` |
| [`events`](events) | Servisler arası olayların RabbitMQ'dan geçtiği altyapı ([ADR 0071](https://github.com/skylab-kulubu/e-skylab/blob/main/docs/adr/0071-cross-service-events-go-through-rabbitmq-and-core-orchestrates.md)): tüketici (servisin açtığı kuyrukları okur, olayı kaynağı ve kimliğiyle `consumed_events`'e işleyicinin işlemiyle aynı veritabanı işleminde yazar; tekrar teslim ikinci etki yapmaz), CloudEvents 1.0 (yapılı ve ikili kip), süreç içi ve gecikmeli yeniden deneme (bekleme kuyrukları, servisin yeniden deneme exchange'i), DLQ, yayıncı onaylı (publisher confirms, mandatory) ayrı yayın bağlantısı, kaynak alarmında bekletmeyen yayın, TLS (`RABBITMQ_TLS`, `RABBITMQ_CA_CERT_FILE`; zincir ve ad doğrulaması), `consumed_events` temizliği. Ölçüler her serviste `skylab_events_*`. | core `internal/events` (taşındı), skymail `internal/events` (kopya) |
| [`events/outbox`](events/outbox) | İşlemsel giden kutusu (transactional outbox): servis kendi mesajını değişikliğin veritabanı işleminde tabloya yazar (`Insert`, yalnız `pgx.Tx`; aynı `id` ikinci kez yazılmaz, `ON CONFLICT DO NOTHING`: hesap silme isteğine verilen cevap gibi tekrarında aynı kalması gereken mesaj belirlenimli kimlik taşır, [ADR 0106](https://github.com/skylab-kulubu/e-skylab/blob/main/docs/adr/0106-account-erasure-reaches-services-over-rabbitmq-as-an-event-with-a-claim-check-and-core-tracks-their-replies.md); gövdede `traceparent` yoksa bağlamın span'i yazılır), CloudEvents gövdesini `NewMessage` kurar. Her kopyadaki aktarıcı (`Relay`) işlem kapandıktan sonra satırları `FOR UPDATE SKIP LOCKED` ile alır, `events.Publisher` ile onaylı (confirms, mandatory) yayımlar ve yalnız onaylananı siler; onaysız satır kalır ve titreşimli (jitter, d/2..d) üstel beklemeyle (d: 1 sn → 5 dk) yeniden denenir, vazgeçilmez; bağlantı kopukken aktarıcı bütünüyle bekler, hatanın düştüğü satır kendi beklemesini de üstüne alır (tek satırın kanal hatası giden kutusunu tıkamaz). Sıra garantisi yok (tüketici kimlikle eler, sıraya dayanmaz). Tablo `Schema` (servis göçüne kopyalar), birikim `outboxmetrics` ile (`Source`, `Metric`), aktarıcının sayaçları `skylab_outbox_published_total{outbox}`, `skylab_outbox_publish_failures_total{outbox,reason}`. | core `internal/coreevents/relay.go` (`core_event_outbox`; taşınmadı, ayrı iş); skymail `exchange_commands` aktarıcısı |
| [`obs`](obs) | Bütün Go servislerinde aynı olan gözlemlenebilirlik: `Setup` OpenTelemetry iz sağlayıcısını `OTEL_*` ortam değişkenlerinden kurar (yalnız W3C `traceparent`, baggage yok; uç tanımlı değilse dışa aktarıcı yok, hiçbir bağlantı yok, span kimlikleri yine üretilir). `NewLogHandler` JSON log satırı (`time` UTC ms, `level` küçük harf, `msg`, `service`, bağlamdan `request_id`, `trace_id`, `span_id`); zerolog kullanan servis ayrı modül `obs/zerologobs`'u kullanır (aynı alanlar; kanca `IDsFrom` ile). `NewHTTP(...).Middleware()` Fiber v3 ara katmanı: `X-Request-Id` (yalnız `^[A-Za-z0-9._-]{1,128}$` kabul, yoksa üretilir), gelen `traceparent`, sunucu span'i, tek erişim satırı, `http_server_request_duration_seconds{method,route,status_code}` ve `http_server_active_requests`; eşleşmeyen rota `unmatched`. `Transport` giden istekte istemci span'i, `traceparent` ve `X-Request-Id`. `RuntimePrometheus` `go_*` ve `process_*` aileleri. | core `log`, skymail/skynotify zerolog ve `requestid` ara katmanı |
| [`pgmigrate`](pgmigrate) (ayrı modül) | golang-migrate göçlerini açılışta uygular: sürüm okunmadan önce alınan danışma kilidi (`pg_try_advisory_lock`, başka görev göç ederken bekler), gömülü en yeni sürüm (`Latest`), DATABASE_URL'deki `pool_*` ayarlarını göç bağlantısından çıkarır, sürümsüz şemada servisin doğruladığı başlangıç sürümü (`BaselineVersion`). **Geri dönüş:** veritabanı sürümü yapının gömülü en yeni göçünden büyük ve dirty değilse hiçbir şey uygulamadan açılır, `Result.Ahead` ile bildirir (servis iki sürümle uyarı yazar). Göçler genişletme–daraltma (expand/contract) kalıbında yazıldığı için önceki sürüm yeni şemada çalışır; geri dönüş önceki sürümü yeniden açmaktır ([ADR 0103](https://github.com/skylab-kulubu/e-skylab/blob/main/docs/adr/0103-products-are-versioned-with-semver-and-a-release-tags-the-image-built-once-on-main.md)). Dirty sürüm ya da yapıda olmayan daha küçük sürüm bugünkü gibi durdurur. core'un kendi göç motoru var; bu yüzden ayrı modül. | skymail, skynotify `internal/migrations/runner.go` |
| [`testkit/postgres`](testkit/postgres) | Testler için tek kullanımlık PostgreSQL: testin kendi kabı (`docker run`, veri tmpfs'te, kap `-v` ile silinir) ya da ortamın gösterdiği sunucuda testin kendi veritabanı. Docker yoksa test atlanır. | core, skymail, skynotify `internal/testpostgres` |
| [`testkit/rabbitmq`](testkit/rabbitmq) | Testler için tek kullanımlık RabbitMQ 4 (Keycloak testleriyle aynı imaj ve özet): düz AMQP ve TLS dinleyicisi (platformunki gibi iki katmanlı CA'dan sertifika), yönetici kanalı, `rabbitmqctl`, kullanıcı ekleme. Docker yoksa test atlanır. | core, skymail `internal/testrabbitmq` |

## Kullanım

```bash
go get github.com/skylab-kulubu/skykit-go@v0.5.0
```

Hata işleyici (Fiber v3):

```go
import "github.com/skylab-kulubu/skykit-go/problem"

func errorHandler(c fiber.Ctx, err error) error {
	var e *problem.Error
	if !errors.As(err, &e) {
		var fe *fiber.Error
		if errors.As(err, &fe) {
			e = problem.FromFiberError(fe)
		} else {
			e = problem.ErrStatusInternalServer
		}
	}
	return problem.SendError(c, e.Status, e)
}

// Bir işleyicide:
return problem.New("address.not_assigned", "Adresin henüz atanmadı.", fiber.StatusNotFound)
```

Hazırlık:

```go
readiness := health.NewReadiness(pool, health.Options{Logger: slog.Default()}) // slog yoksa Logf: log.Printf
app.Get("/readyz", func(c fiber.Ctx) error {
	if err := readiness.Check(c.Context()); err != nil {
		c.Set(fiber.HeaderCacheControl, "no-store")
		c.Set(fiber.HeaderRetryAfter, "1")
		return problem.ErrServiceUnavailable
	}
	return c.SendStatus(fiber.StatusNoContent)
})
// Kapanışta önce: readiness.Drain()
```

Giden kutusu ölçüleri:

```go
var outboxes = []outboxmetrics.Outbox{
	{Name: "ticket_notifications", Reasons: []outboxmetrics.Reason{outboxmetrics.Expired, outboxmetrics.Refused}},
}
var GivenUp = outboxmetrics.NewCounters(outboxes...) // işçiler: GivenUp.GaveUp("ticket_notifications", "", outboxmetrics.Refused, 1)

sql, err := outboxmetrics.Query([]outboxmetrics.Source{{Outbox: "ticket_notifications", Due: "created_at"}})
gauges := outboxmetrics.NewGauges(outboxmetrics.PostgresReader(pool, sql), outboxmetrics.GaugeOptions{Outboxes: outboxes})
done := gauges.Maintain(ctx, outboxmetrics.DefaultRefreshInterval, func(err error) { log.Print(err) })
// /v1/metrics: gauges.Prometheus() + GivenUp.Prometheus()
```

Olaylar (servis kendi anahtarını, kuyruklarını, işleyicilerini ve yeniden deneme exchange'ini tutar):

```go
import "github.com/skylab-kulubu/skykit-go/events"

broker, err := events.BrokerFromEnv(os.Getenv) // RABBITMQ_HOST, _PORT, _VHOST, _USERNAME, _PASSWORD, _TLS, _CA_CERT_FILE
if err != nil {
	log.Fatal(err) // değişkenin adını söyler, değerini değil
}
broker.ConnectionName = "skymail-backend" // yönetim arayüzünde; yayın bağlantısı skymail-backend-publisher

store := events.NewPostgres(pool) // consumed_events: tablo servisin kendi göçünde (events.Schema)
publishing := events.NewPublishConnection(broker)
consumer, err := events.NewConsumer(broker, store, events.Options{
	RetryExchange: "skymail.retry", // zorunlu
	Publishing:    publishing,
	Logger:        slog.Default(), // slog yoksa Logf: log.Printf (JSON metin)
})
err = consumer.Subscribe(events.Subscription{Queue: "skymail.core", Handle: handle})
done := consumer.Run(ctx)
cleanup := events.NewRetention(store, nil)
cleanup.SetLogger(slog.Default())
cleanup.Run(ctx)
// /v1/metrics: consumer.Prometheus() + cleanup.Prometheus() + publishing.Prometheus()
```

Kendi olaylarını yayımlayan servis: `events.NewPublisher(publishing, "core.events", "core")` ve `Publish` (onay gelene kadar bekler; hata türü `events.PublishFailure`).

Kendi mesajını giden kutusundan yayımlayan servis (`events/outbox`):

```go
import "github.com/skylab-kulubu/skykit-go/events/outbox"

box, err := outbox.New("skynotify_event_outbox") // tablo: box.Schema(), servisin kendi göçünde
publisher := events.NewPublisher(publishing, "skynotify.events", "skynotify")
relay := outbox.NewRelay(pool, box, publisher, outbox.RelayOptions{Logger: slog.Default()})
done := relay.Run(ctx)

// Değişikliğin işleminde (tx pgx.Tx; havuzla yazmak işlemin dışına düşer):
m, err := outbox.NewMessage(ctx, outbox.Event{ID: id, Source: "https://notify.yildizskylab.com",
	Type: "com.yildizskylab.skynotify.account.erasure_completed", RoutingKey: "skynotify.account.erasure_completed",
	DataSchema: "tag:yildizskylab.com,2026:schema:skynotify.account.erasure_completed:1", Time: now, Data: reply})
inserted, err := box.Insert(ctx, tx, m) // false: bu id zaten giden kutusunda
// tx.Commit'ten sonra: relay.Wake()

// /v1/metrics: outbox.Prometheus(relay) + outboxmetrics.Gauges (outboxmetrics.Query([]outboxmetrics.Source{box.Source()}),
// GaugeOptions{Outboxes: []outboxmetrics.Outbox{box.Metric()}}; yayın kapalı kurulumda Metric()'in NoAge'i true)
// Kapanış: ctx iptal → <-done → publisher.Close() → publishing.Close()
```

Kendi kuyruk döngüsü olan süreç (ör. SkyMail'in Exchange işçisi): `events.Dial(broker, "ad")` tüketicinin bağlantı ayarlarıyla (SASL PLAIN, heartbeat, TLS açıksa zincir ve ad doğrulaması) bağlanır; bağlantı çağıranındır (`NotifyClose` ile kopmayı görür, bekleyip yeniden çağırır). CloudEvents olmayan mesajlar (komut, sonuç) `events.NewMessagePublisher(events.NewNamedPublishConnection(broker, "ad"), "exchange")` ve `Publish(ctx, key, amqp.Publishing)` ile aynı onaylı, mandatory yoldan gider; bağlantı koptuysa sonraki yayın yeniden bağlanır. `publishing.State()` bağlantının açık/engelli durumunu verir. Böyle bir döngü her mesajı tüketicinin span'iyle işler: `ctx, span := events.StartProcess(ctx, events.Event{Queue: q, ID: d.MessageId, Type: d.Type, TraceParent: events.TraceParentFromHeaders(d.Headers)}, d.RoutingKey)`, iş bitince `span.End()`. `TraceParentFromHeaders` `MessagePublisher`'ın yazdığı `traceparent` başlığını (ikili kip CloudEvent'te `cloudEvents_traceparent`'ı) okur.

Tüketicinin, temizliğin ve hazırlığın log satırları: `Logger` (`*slog.Logger`) verilirse slog kaydı (ileti olayın adı, ör. `events_handled`; uyarılar `warn`; tüketici span'inin `trace_id` ve `span_id`'si üye), verilmezse `Logf` ile JSON metin (`{"event":"events_handled",...}`), ikisi de yoksa hiçbir şey. Hata metinleri maskelenir (PostgreSQL iletisi SQLSTATE'e, e-posta ve IPv4 adresi `[e-mail]`/`[ip]`'e, parola `[redacted]`'a).

- `slog.SetDefault(obs.NewLogHandler(...))` olan serviste `Logger: slog.Default()` verin: `Logf: log.Printf` satırı JSON log'un `msg`'ine metin olarak girer.
- **zerolog kullanan servis (SkyMail, SkyNotify)** de `Logger` verir: `slog.New(obs.NewLogHandler(os.Stdout, obs.LogOptions{Service: "skymail-backend"}))` (zerologobs'un satırlarıyla aynı alanlar). `Logf: log.Printf` ya da zerolog'a köprü metin satırı üretir.
- **Satır biçimi değişir:** `Logger` yolunda olayın adı `"msg":"events_handled"`, `Logf` yolunda (eskisi gibi) `"event":"events_handled"`. Bu satırları arayan ops betikleri, uyarılar ve Loki sorguları geçişte iki biçimi de aramalı (`msg` ya da `event`).

Gözlemlenebilirlik (`obs`). Servis başlarken:

```go
import "github.com/skylab-kulubu/skykit-go/obs"

shutdown, err := obs.Setup(ctx, obs.Config{ServiceName: "skymail-backend"}) // OTEL_SERVICE_NAME varsa o
if err != nil {
	log.Fatal(err) // desteklenmeyen OTEL_TRACES_EXPORTER/protokol ya da bozuk OTEL_RESOURCE_ATTRIBUTES
}
defer shutdown(context.Background()) // kapanışta kalan span'leri gönderir
slog.SetDefault(slog.New(obs.NewLogHandler(os.Stdout, obs.LogOptions{Service: "skymail-backend"})))

httpObs := obs.NewHTTP(obs.HTTPOptions{}) // Skip: nil = /health, /ready, /healthz, /readyz, /livez, /metrics, /v1/health, /v1/ready, /v1/metrics
app.Use(httpObs.Middleware())             // ilk ara katman, recover'dan önce
keycloak := &http.Client{Transport: obs.Transport(nil)}
// /v1/metrics: httpObs.Prometheus() + obs.RuntimePrometheus() + ...
```

- Ortam: `OTEL_SERVICE_NAME`, `OTEL_RESOURCE_ATTRIBUTES=deployment.environment.name=production`, `OTEL_EXPORTER_OTLP_ENDPOINT=http://otel-collector:4318` (OTLP/HTTP), `OTEL_TRACES_SAMPLER=parentbased_always_on` (varsayılan). Uç yoksa ya da `OTEL_TRACES_EXPORTER=none` ise hiçbir span süreçten çıkmaz; log'daki kimlikler ve giden `traceparent` yine çalışır, davranış değişmez.
- İşleyicide bağlam `c.Context()` (ya da `c`): `slog.InfoContext(c.Context(), ...)` satırına `request_id`, `trace_id`, `span_id` kendiliğinden girer; giden istek `http.NewRequestWithContext(c.Context(), ...)`.
- Ara katman işleyicinin döndürdüğü hatayı uygulamanın hata işleyicisine kendisi verir (ölçülen durum kodu istemcinin aldığıdır) ve `nil` döner.
- `route`: eşleşen rotanın şablonu. Rotadan önce yanıtlayan ara katmanın isteği (kökte ya da grupta `Use` ile takılı kimlik reddi 401/403) o isteği karşılayacak rotanın şablonunu alır (`/v1/users/:id`; Fiber'in `c.Endpoint()`'i, zincir koşmadan okunur). Karşılayacak rota yoksa en derin `Use`'un öneki (`app.Use("/t/o", h.Open)` 200 → `/t/o`; `/v1` grubunun reddettiği rotasız istek → `/v1`), o da kökse `unmatched` (kökteki ara katmanın yanıtladığı, rotası olmayan CORS ön uçuşu; 404).
- `Skip` yolları büyük/küçük harf ve sondaki `/` gözetmeden eşleşir (`/Healthz/` = `/healthz`), Fiber'in varsayılan yönlendirmesi gibi.
- `tracestate` taşınmaz: ara katman gelen `tracestate`'i okumaz, `Transport` giden isteğe koymaz (isteğinkini de siler). Dışarıdaki bir çağıranın değeri üçüncü tarafa (Graph) gitmesin; servislerimizin hiçbiri kendi `tracestate`'ini yazmaz.
- Erişim satırı `HTTPOptions.Logger`'a, o yoksa `slog.Default()`'a yazılır. **zerolog kullanan serviste (SkyMail, SkyNotify) `HTTPOptions.Logger` verilmez ve `slog.SetDefault(...)` yapılmazsa erişim satırı Go'nun varsayılan düz metniyle çıkar** (`2026/12/07 10:00:00 INFO http request method=GET ...`), JSON değil: ya `slog.SetDefault(slog.New(obs.NewLogHandler(os.Stdout, ...)))` ya da `HTTPOptions{Logger: slog.New(obs.NewLogHandler(os.Stdout, ...))}`. İkisi de zerologobs'un satırlarıyla aynı alanları yazar.
- zerolog: ayrı modül `github.com/skylab-kulubu/skykit-go/obs/zerologobs` (slog servislerine zerolog bağımlılığı gelmesin diye; etiketi `obs/zerologobs/vX.Y.Z`):

  ```go
  import "github.com/skylab-kulubu/skykit-go/obs/zerologobs" // go get github.com/skylab-kulubu/skykit-go/obs/zerologobs@v0.5.0

  log.Logger = zerologobs.New(os.Stdout, "skymail-backend") // time UTC ms, level küçük harf, msg, service; Hook
  log.Info().Ctx(c.Context()).Msg("adres atandı")          // request_id, trace_id, span_id bağlamdan
  ```

  `New` `zerologobs.Configure()`'ı çağırır: zerolog'un süreç geneli ayarları (`MessageFieldName = "msg"`, zaman biçimi RFC 3339 UTC ms, `trace` → `debug`, `fatal`/`panic` → `error`). Kendi logger'ını kuran servis `Configure()` ve `.Hook(zerologobs.Hook{})` kullanır; kimlik alanlarını kendisi yazmaz (iki kez çıkar).
- Olaylar: `events.Publisher.Publish(ctx, …)` gövdede `traceparent` yoksa bağlamdaki span'i yazar (giden kutusu satırınınki korunur); `MessagePublisher` başlığa yazar; tüketici işleyiciyi olayın `traceparent`'ının çocuğu olan `process <kuyruk>` span'inde çalıştırır. Kayıttan devam eden iş: `obs.ContextWithTraceParent(ctx, tp)`, kayda yazmak için `obs.TraceParent(ctx)`.

Test veritabanı ve broker'ı:

```go
var fixture = postgres.Fixture{Name: "skymail", ImageEnv: "SKYMAIL_TEST_POSTGRES_IMAGE", Memory: "512m"}

func TestSomething(t *testing.T) {
	pool := fixture.Start(t)
	// ...
}

var brokerFixture = rabbitmq.Fixture{Name: "skymail", ImageEnv: "SKYMAIL_TEST_RABBITMQ_IMAGE"}

func TestBroker(t *testing.T) {
	broker := brokerFixture.Start(t) // broker.Host, Port, TLSPort, CAFile
	broker.AddUser(t, "skymail_test", "parola", "^$", `^skymail\.retry$`, `^skymail\.[a-z]+$`)
	admin := broker.Admin(t)
	// ...
}
```

Açılışta göç (ayrı modül; etiketi `pgmigrate/vX.Y.Z`):

```go
import "github.com/skylab-kulubu/skykit-go/pgmigrate" // go get github.com/skylab-kulubu/skykit-go/pgmigrate@v0.7.0

result, err := pgmigrate.Run(ctx, pgmigrate.Options{
	DatabaseURL: cfg.DatabaseURL,
	Migrations:  dbmigrations.Files, // embed.FS: *.up.sql, *.down.sql
	LockName:    "skymail-backend migrations",
})
if errors.Is(err, pgmigrate.ErrUnversionedSchema) {
	// servisin kendi metni
}
if result.Ahead { // eski yapı yeni şemada: hiçbir göç uygulanmadı
	log.Warn().Uint("version", result.Version).Uint("embedded_version", result.Latest).Msg("...")
}
```

Belgeler: `go doc github.com/skylab-kulubu/skykit-go/<paket>` ya da [pkg.go.dev](https://pkg.go.dev/github.com/skylab-kulubu/skykit-go).

## Sürümleme

- [SemVer](https://semver.org/lang/tr/) git etiketi `vX.Y.Z`; her etiketin GitHub Release'i (`gh release create vX.Y.Z --generate-notes`). Repo public olduğu için proxy.golang.org etiketi kimliksiz alır: GOPRIVATE, token ve Docker derleme sırrı gerekmez.
- `v0.x` kararlı sürüm öncesidir: kıran değişiklik minor sürümde (`v0.2.0`) gelir, release notu "kıran" diye yazar. Kararlı olunca `v1.0.0`; ondan sonra kıran değişiklik `/v2` modül yolu ister.
- Etiket değişmez: proxy bir etiketi bir kez önbelleğe alır. Yanlış sürüm silinmez ya da yeniden yazılmaz; go.mod'a `retract` ve yeni yama sürümü.
- Servisler Dependabot'un haftalık gruplu PR'ıyla yükseltir; platformun güncelleme botu Dependabot'tur ([ADR 0064](https://github.com/skylab-kulubu/e-skylab/blob/main/docs/adr/0064-public-sites-take-only-tokens-and-interactive-components-from-skylcn-ui.md)). Servisler arası uyumu modül sürümü değil sözleşme (AsyncAPI) sağlar.
- Go sürümü: go.mod'daki `go 1.27.0` en düşük sürümdür, servislerin derlediği Go. CI testleri hem bununla hem en yeni Go ile koşar.

## Katkı

Ne girer, nasıl yazılır, nasıl yayımlanır: [CONTRIBUTING.md](CONTRIBUTING.md). Kısaca: en az iki serviste kullanılan, iş kuralı taşımayan altyapı kodu; servislere özgü ad ve sabit parametre olur; modül hiçbir servis paketini içe aktarmaz; her değişiklik testli, PR ile.

CI (`.github/workflows/checks.yml`, zorunlu denetim `gate`): gofmt, `go mod tidy`, `go vet`, staticcheck, govulncheck, `go test -race` (Docker'la PostgreSQL ve RabbitMQ; hiçbir test atlanamaz).

## Lisans

[MIT](LICENSE). SkyNotify'dan gelen dosyaların telif satırı ve listesi: [THIRD_PARTY_NOTICES.md](THIRD_PARTY_NOTICES.md).
