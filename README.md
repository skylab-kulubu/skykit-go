# skykit-go

SKY LAB'ın Go servislerinin (core-backend, skymail-backend, skynotify-backend) ortak paketleri: birden çok serviste aynı yazılmış, iş kuralı taşımayan altyapı kodu tek yerde. Servisler kopya tutmak yerine modülü sürümle çeker.

Ekosistemin geneli (bağlam sözlüğü `CONTEXT.md`, mimari kararlar `docs/adr/`) [skylab-kulubu/e-skylab](https://github.com/skylab-kulubu/e-skylab) deposundadır.

> **English.** Shared Go packages of SKY LAB's services: one module, several packages, released with SemVer tags through the Go module proxy (`go get github.com/skylab-kulubu/skykit-go@v0.4.0`). Packages: `problem` (RFC 9457 problem details and application errors), `health` (readiness), `outboxmetrics` (the `skylab_outbox_*` Prometheus families), `events` (the RabbitMQ consumer of Integration events, the confirmed publisher, delayed retries, TLS, the `skylab_events_*` families), `events/outbox` (the transactional outbox and its confirmed relay), `testkit/postgres` and `testkit/rabbitmq` (a disposable PostgreSQL and RabbitMQ for tests). `v0.x`: the API may still change between minor versions. MIT licensed.

## Paketler

| Paket | Ne yapar | Bugün kopyası olan |
|---|---|---|
| [`problem`](problem) | RFC 9457 hata gövdesi (`application/problem+json`): `Problem` yazar ve okur (Fiber `Send`, net/http `Write`); servisin döndürdüğü `Error` (kod, ileti, parametre, `Retry-After`) ve ortak `server.*` hata kataloğu. `instance` isteğin yolu, sorgusuz. | skymail, skynotify `internal/apperrors`; core `internal/handlers/problem.go` |
| [`health`](health) | Hazırlık (`Readiness`): görev kapanmıyor ve kendi veritabanı cevap veriyor mu; tek ping'i bütün çağıranlar paylaşır, cevap 1 sn yeniden kullanılır, kapanışta `Drain`. `skylab_readiness_database_failures_total`. | core, skymail, skynotify `internal/health` |
| [`outboxmetrics`](outboxmetrics) | Giden kutularının ortak ölçüleri: `skylab_outbox_pending`, `_oldest_pending_seconds`, `_given_up_total`, `_read_errors_total`, `_last_read_timestamp_seconds`. Vazgeçme sayacı (`Counters`), veritabanından okunan birikim (`Gauges`), tablo başına tek sorgu (`Query`, `PostgresReader`). İsteğe bağlı `kind` etiketi. | core `internal/outbox`; skymail `internal/notices/metrics.go` |
| [`events`](events) | RabbitMQ olay altyapısı (ADR-0071): tüketici (servisin açtığı kuyrukları okur, olayı kaynağı ve kimliğiyle `consumed_events`'e işleyicinin işlemiyle aynı veritabanı işleminde yazar; tekrar teslim ikinci etki yapmaz), CloudEvents 1.0 (yapılı ve ikili kip), süreç içi ve gecikmeli yeniden deneme (bekleme kuyrukları, servisin yeniden deneme exchange'i), DLQ, yayıncı onaylı (publisher confirms, mandatory) ayrı yayın bağlantısı, kaynak alarmında bekletmeyen yayın, TLS (`RABBITMQ_TLS`, `RABBITMQ_CA_CERT_FILE`; zincir ve ad doğrulaması), `consumed_events` temizliği. Ölçüler her serviste `skylab_events_*`. | core `internal/events` (taşındı), skymail `internal/events` (kopya) |
| [`events/outbox`](events/outbox) | İşlemsel giden kutusu (transactional outbox): servis kendi mesajını değişikliğin veritabanı işleminde tabloya yazar (`Insert`; aynı `id` ikinci kez yazılmaz, `ON CONFLICT DO NOTHING`: ADR-0106 cevaplarının belirlenimli kimliği), her kopyadaki aktarıcı (`Relay`) işlem kapandıktan sonra satırları `FOR UPDATE SKIP LOCKED` ile alır, `events.Publisher` ile onaylı (confirms, mandatory) yayımlar ve yalnız onaylananı siler; onaysız (bağlantı yok, kaynak alarmı, nack, `basic.return`, zaman aşımı) satır kalır, 1 sn'den 5 dk'ya üstel ertelenir, vazgeçilmez. Tablo şeması `Schema` (servis göçüne kopyalar), birikim `outboxmetrics` ile (`Source`, `Metric`), aktarıcının sayaçları `skylab_outbox_published_total`, `skylab_outbox_publish_failures_total{reason}`. | core `internal/coreevents/relay.go` (`core_event_outbox`; taşınmadı, ayrı iş); skymail `exchange_commands` aktarıcısı |
| [`testkit/postgres`](testkit/postgres) | Testler için tek kullanımlık PostgreSQL: testin kendi kabı (`docker run`, veri tmpfs'te, kap `-v` ile silinir) ya da ortamın gösterdiği sunucuda testin kendi veritabanı. Docker yoksa test atlanır. | core, skymail, skynotify `internal/testpostgres` |
| [`testkit/rabbitmq`](testkit/rabbitmq) | Testler için tek kullanımlık RabbitMQ 4 (Keycloak testleriyle aynı imaj ve özet): düz AMQP ve TLS dinleyicisi (platformunki gibi iki katmanlı CA'dan sertifika), yönetici kanalı, `rabbitmqctl`, kullanıcı ekleme. Docker yoksa test atlanır. | core, skymail `internal/testrabbitmq` |

## Kullanım

```bash
go get github.com/skylab-kulubu/skykit-go@v0.4.0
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
readiness := health.NewReadiness(pool, health.Options{Logf: log.Printf})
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
	Logf:          log.Printf,
})
err = consumer.Subscribe(events.Subscription{Queue: "skymail.core", Handle: handle})
done := consumer.Run(ctx)
cleanup := events.NewRetention(store, log.Printf)
cleanup.Run(ctx)
// /v1/metrics: consumer.Prometheus() + cleanup.Prometheus() + publishing.Prometheus()
```

Kendi olaylarını yayımlayan servis: `events.NewPublisher(publishing, "core.events", "core")` ve `Publish` (onay gelene kadar bekler; hata türü `events.PublishFailure`).

Kendi mesajını giden kutusundan yayımlayan servis (`events/outbox`):

```go
import "github.com/skylab-kulubu/skykit-go/events/outbox"

box, err := outbox.New("skynotify_event_outbox") // tablo: box.Schema(), servisin kendi göçünde
publisher := events.NewPublisher(publishing, "skynotify.events", "skynotify")
relay := outbox.NewRelay(pool, box, publisher, outbox.RelayOptions{Logf: log.Printf})
done := relay.Run(ctx)

// Değişikliğin işleminde:
inserted, err := box.Insert(ctx, tx, outbox.Message{ID: id, RoutingKey: "skynotify.account.erasure_completed",
	Type: "com.yildizskylab.skynotify.account.erasure_completed", Body: cloudEvent})
// tx.Commit'ten sonra: relay.Wake()

// /v1/metrics: relay.Prometheus() + outboxmetrics.Gauges (outboxmetrics.Query([]outboxmetrics.Source{box.Source()}),
// GaugeOptions{Outboxes: []outboxmetrics.Outbox{box.Metric()}})
```

Kendi kuyruk döngüsü olan süreç (ör. SkyMail'in Exchange işçisi): `events.Dial(broker, "ad")` tüketicinin bağlantı ayarlarıyla (SASL PLAIN, heartbeat, TLS açıksa zincir ve ad doğrulaması) bağlanır; bağlantı çağıranındır (`NotifyClose` ile kopmayı görür, bekleyip yeniden çağırır). CloudEvents olmayan mesajlar (komut, sonuç) `events.NewMessagePublisher(events.NewNamedPublishConnection(broker, "ad"), "exchange")` ve `Publish(ctx, key, amqp.Publishing)` ile aynı onaylı, mandatory yoldan gider; bağlantı koptuysa sonraki yayın yeniden bağlanır. `publishing.State()` bağlantının açık/engelli durumunu verir.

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

Belgeler: `go doc github.com/skylab-kulubu/skykit-go/<paket>` ya da [pkg.go.dev](https://pkg.go.dev/github.com/skylab-kulubu/skykit-go).

## Sürümleme

- [SemVer](https://semver.org/lang/tr/) git etiketi `vX.Y.Z`; her etiketin GitHub Release'i (`gh release create vX.Y.Z --generate-notes`). Repo public olduğu için proxy.golang.org etiketi kimliksiz alır: GOPRIVATE, token ve Docker derleme sırrı gerekmez.
- `v0.x` kararlı sürüm öncesidir: kıran değişiklik minor sürümde (`v0.2.0`) gelir, release notu "kıran" diye yazar. Kararlı olunca `v1.0.0`; ondan sonra kıran değişiklik `/v2` modül yolu ister.
- Etiket değişmez: proxy bir etiketi bir kez önbelleğe alır. Yanlış sürüm silinmez ya da yeniden yazılmaz; go.mod'a `retract` ve yeni yama sürümü.
- Servisler Dependabot'un haftalık gruplu PR'ıyla yükseltir (ADR-0064). Servisler arası uyumu modül sürümü değil sözleşme (AsyncAPI) sağlar.
- Go sürümü: go.mod'daki `go 1.27.0` en düşük sürümdür, servislerin derlediği Go. CI testleri hem bununla hem en yeni Go ile koşar.

## Katkı

Ne girer, nasıl yazılır, nasıl yayımlanır: [CONTRIBUTING.md](CONTRIBUTING.md). Kısaca: en az iki serviste kullanılan, iş kuralı taşımayan altyapı kodu; servislere özgü ad ve sabit parametre olur; modül hiçbir servis paketini içe aktarmaz; her değişiklik testli, PR ile.

CI (`.github/workflows/checks.yml`, zorunlu denetim `gate`): gofmt, `go mod tidy`, `go vet`, staticcheck, govulncheck, `go test -race` (Docker'la PostgreSQL; hiçbir test atlanamaz).

## Lisans

[MIT](LICENSE). SkyNotify'dan gelen dosyaların telif satırı ve listesi: [THIRD_PARTY_NOTICES.md](THIRD_PARTY_NOTICES.md).
