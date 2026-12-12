# Katkı

## Ne girer

- En az iki serviste kullanılan (ya da kopyası olan), iş kuralı taşımayan altyapı kodu: hata gövdesi, sağlık, ölçü aileleri, mesaj kuyruğu istemcisi, test yardımcıları.
- Girmez: bir ürünün kuralı, hata kodu ya da metni (`address.not_assigned` SkyMail'de kalır), tek serviste kullanılan kod, birkaç satırlık yardımcı (geri çekilme hesabı gibi).
- Yeni kopya yerine modül: ikinci servis aynı kodu isterse kopyalamaz, buraya taşır.

## Nasıl yazılır

- Modül hiçbir servis paketini içe aktarmaz. Servise özgü ad, sabit, kuyruk ya da metrik öneki parametredir (`Fixture.Name`, `outboxmetrics.Outbox`), sabit değil.
- Bir ölçünün adı her serviste aynıdır (`skylab_*`); servis kazıma hedefinden ayrılır, etiketten değil. Etiketlerde kişi, adres, kimlik ya da grup yolu olmaz.
- Bağımlılık az: standart kütüphane, Fiber v3, pgx v5, amqp091-go (RabbitMQ'nun Go istemcisi), OpenTelemetry Go (API, SDK ve OTLP/HTTP iz dışa aktarıcısı; `obs` ve `events`), google/uuid. Yeni bir bağımlılık tüketicilerin hepsine gelir; gerekçesi PR'da yazar. Yalnız bazı servislerin istediği bağımlılık ayrı go.mod'lu alt modüle girer (`obs/zerologobs`: zerolog; `pgmigrate`: golang-migrate, core'un kendi göç motoru var).
- Ölçü aileleri client_golang olmadan, `internal/prom` metin yazıcısıyla yazılır. Log ve span özniteliklerinde ham yol, sorgu dizesi, IP, e-posta ve hata metni olmaz (route şablonu, hata türü olur).
- go.mod'daki gereksinimler en düşük sürümdür (Go'nun MVS'i): bir bağımlılığı yalnız gerektiğinde (düzeltme, güvenlik) yükseltin, tüketicilerin hepsini de yükseltir.
- Kod ve yorumlar İngilizce (servislerle aynı); README, CONTRIBUTING, PR ve release notları Türkçe.
- Başka bir depodan gelen dosyanın başına kaynağı (depo@commit, dosya) yazılır; MIT telifli kaynakta telif satırı ve [THIRD_PARTY_NOTICES.md](THIRD_PARTY_NOTICES.md) tablosu.

## Test

```bash
go test -race ./...
(cd obs/zerologobs && go test -race ./...) # ayrı modül; go.mod'undaki replace ile depodaki obs'u kullanır
(cd pgmigrate && go test -race ./...)      # ayrı modül; replace ile depodaki testkit/postgres'i kullanır
```

- Her değişiklik testle gelir. Veritabanı testleri `testkit/postgres` ile Docker'da kendi kaplarını açar; Docker yoksa atlanır, CI'da atlanan test kırmızıdır.
- Her PR'da `Checks` koşusunun `coverage` özeti, taban ile PR'ın birleşmiş halini aynı Go sürümünde karşılaştırır. Her paket için kendi testlerinin çalıştırdığı Go ifadeleri sayılır. Özet, ana modül ile `obs/zerologobs` ve `pgmigrate` için toplam kapsamı ve farkı yüzde puanla gösterir. `tools` kapsam dışıdır. Bir test atlanırsa veya ölçüm tamamlanamazsa yüzde yayımlanmaz. Kapsam eşiği yoktur. İncelemede yeni kodun testlerine bakın.
- Denetimler yerelde de koşar:

```bash
gofmt -l .
go vet ./...
go tool -modfile=tools/go.mod staticcheck ./...
go tool -modfile=tools/go.mod govulncheck ./...
bash .github/scripts/coverage-test.sh
```

## Bir servisle birlikte geliştirmek

Modül ve servis aynı anda değişiyorsa servisin kökünde, commit edilmeyen bir `go.work`:

```bash
go work init . ../skykit-go
```

Servis PR'ı ancak modülün yeni etiketi yayımlanınca, go.mod o etiketi gösterir hâlde birleşir.

## Yayın

1. Değişiklikler main'e PR ile girer (zorunlu denetim `gate`).
2. Sürüm: kıran değişiklik varsa minor (`v0.x` boyunca), yeni özellik minor, yalnız düzeltme patch.
3. main'in ucuna etiket ve release:

```bash
git tag -a v0.2.0 -m v0.2.0 origin/main
git push origin v0.2.0
gh release create v0.2.0 --verify-tag --generate-notes
```

4. `obs/zerologobs` ya da `pgmigrate` değiştiyse (ya da modülün yeni sürümünü istiyorsa) aynı commit'e kendi etiketi, ana modülün etiketinden sonra: `git tag -a obs/zerologobs/v0.5.0 -m obs/zerologobs/v0.5.0 origin/main` ve push. go.mod'u ana modülün o sürümünü ister; `replace` yalnız depoda geçerlidir.
5. Release notunda kıran değişiklik ve gerekiyorsa "topoloji gerektirir" (RabbitMQ'da ops değişikliği isteyen sürüm) satırı.
6. Etiket silinmez, yeniden yazılmaz. Yanlış sürüm: go.mod'a `retract v0.2.0 // neden` ve yeni patch etiketi.
