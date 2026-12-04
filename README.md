# skykit-go

SKY LAB'ın Go servislerinin (core-backend, skymail-backend, skynotify-backend) ortak paketleri: birden çok serviste aynı yazılmış, iş kuralı taşımayan altyapı kodu tek yerde. Servisler kopya tutmak yerine modülü sürümle çeker.

Ekosistemin geneli (bağlam sözlüğü `CONTEXT.md`, mimari kararlar `docs/adr/`) [skylab-kulubu/e-skylab](https://github.com/skylab-kulubu/e-skylab) deposundadır.

> **English.** Shared Go packages of SKY LAB's services: one module, several packages, released with SemVer tags through the Go module proxy (`go get github.com/skylab-kulubu/skykit-go@v0.1.0`). Packages: `problem` (RFC 9457 problem details and application errors), `health` (readiness), `outboxmetrics` (the `skylab_outbox_*` Prometheus families), `testkit/postgres` (a disposable PostgreSQL for tests). `v0.x`: the API may still change between minor versions. MIT licensed.

## Paketler

| Paket | Ne yapar | Bugün kopyası olan |
|---|---|---|
| [`problem`](problem) | RFC 9457 hata gövdesi (`application/problem+json`): `Problem` yazar ve okur (Fiber `Send`, net/http `Write`); servisin döndürdüğü `Error` (kod, ileti, parametre, `Retry-After`) ve ortak `server.*` hata kataloğu. `instance` isteğin yolu, sorgusuz. | skymail, skynotify `internal/apperrors`; core `internal/handlers/problem.go` |
| [`health`](health) | Hazırlık (`Readiness`): görev kapanmıyor ve kendi veritabanı cevap veriyor mu; tek ping'i bütün çağıranlar paylaşır, cevap 1 sn yeniden kullanılır, kapanışta `Drain`. `skylab_readiness_database_failures_total`. | core, skymail, skynotify `internal/health` |
| [`outboxmetrics`](outboxmetrics) | Giden kutularının ortak ölçüleri: `skylab_outbox_pending`, `_oldest_pending_seconds`, `_given_up_total`, `_read_errors_total`, `_last_read_timestamp_seconds`. Vazgeçme sayacı (`Counters`), veritabanından okunan birikim (`Gauges`), tablo başına tek sorgu (`Query`, `PostgresReader`). İsteğe bağlı `kind` etiketi. | core `internal/outbox`; skymail `internal/notices/metrics.go` |
| [`testkit/postgres`](testkit/postgres) | Testler için tek kullanımlık PostgreSQL: testin kendi kabı (`docker run`, veri tmpfs'te, kap `-v` ile silinir) ya da ortamın gösterdiği sunucuda testin kendi veritabanı. Docker yoksa test atlanır. | core, skymail, skynotify `internal/testpostgres` |

Sırada (ayrı PR): `events` (RabbitMQ tüketicisi, yayıncı, gecikmeli yeniden deneme, `skylab_events_*`) ve `testkit/rabbitmq`; core-backend #537 ve skymail-backend #21 birleşince taşınır.

## Kullanım

```bash
go get github.com/skylab-kulubu/skykit-go@v0.1.0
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

Test veritabanı:

```go
var fixture = postgres.Fixture{Name: "skymail", ImageEnv: "SKYMAIL_TEST_POSTGRES_IMAGE", Memory: "512m"}

func TestSomething(t *testing.T) {
	pool := fixture.Start(t)
	// ...
}
```

Belgeler: `go doc github.com/skylab-kulubu/skykit-go/<paket>` ya da [pkg.go.dev](https://pkg.go.dev/github.com/skylab-kulubu/skykit-go).

## Sürümleme

- [SemVer](https://semver.org/lang/tr/) git etiketi `vX.Y.Z`; her etiketin GitHub Release'i (`gh release create vX.Y.Z --generate-notes`). Repo public olduğu için proxy.golang.org etiketi kimliksiz alır: GOPRIVATE, token ve Docker derleme sırrı gerekmez.
- `v0.x` kararlı sürüm öncesidir: kıran değişiklik minor sürümde (`v0.2.0`) gelir, release notu "kıran" diye yazar. Kararlı olunca `v1.0.0`; ondan sonra kıran değişiklik `/v2` modül yolu ister.
- Etiket değişmez: proxy bir etiketi bir kez önbelleğe alır. Yanlış sürüm silinmez ya da yeniden yazılmaz; go.mod'a `retract` ve yeni yama sürümü.
- Servisler Dependabot'un haftalık gruplu PR'ıyla yükseltir (ADR-0064). Servisler arası uyumu modül sürümü değil sözleşme (AsyncAPI) sağlar.
- Go sürümü: go.mod'daki `go 1.25.0` en düşük sürümdür, servislerin derlediği Go. CI testleri hem bununla hem en yeni Go ile koşar.

## Katkı

Ne girer, nasıl yazılır, nasıl yayımlanır: [CONTRIBUTING.md](CONTRIBUTING.md). Kısaca: en az iki serviste kullanılan, iş kuralı taşımayan altyapı kodu; servislere özgü ad ve sabit parametre olur; modül hiçbir servis paketini içe aktarmaz; her değişiklik testli, PR ile.

CI (`.github/workflows/checks.yml`, zorunlu denetim `gate`): gofmt, `go mod tidy`, `go vet`, staticcheck, govulncheck, `go test -race` (Docker'la PostgreSQL; hiçbir test atlanamaz).

## Lisans

[MIT](LICENSE). SkyNotify'dan gelen dosyaların telif satırı ve listesi: [THIRD_PARTY_NOTICES.md](THIRD_PARTY_NOTICES.md).
