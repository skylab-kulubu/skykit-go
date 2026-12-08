# Üçüncü taraf bildirimleri

Bu depodaki bazı dosyalar [skylab-kulubu/skynotify-backend](https://github.com/skylab-kulubu/skynotify-backend) deposunun `de5251439eeb2f0346735f8fa058c0c80e4eee57` commit'indeki dosyalardan (çoğu [skylab-kulubu/core-backend](https://github.com/skylab-kulubu/core-backend) `1e82b093` ve [skylab-kulubu/skymail-backend](https://github.com/skylab-kulubu/skymail-backend) `44085e6` kopyalarıyla birlikte) uyarlanmıştır. Her birinin başında kaynağı ve telif satırı yazar. O dosyalar aşağıdaki MIT lisansı altındadır:

```text
MIT License

Copyright (c) 2026 Enes Genç

Permission is hereby granted, free of charge, to any person obtaining a copy
of this software and associated documentation files (the "Software"), to deal
in the Software without restriction, including without limitation the rights
to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
copies of the Software, and to permit persons to whom the Software is
furnished to do so, subject to the following conditions:

The above copyright notice and this permission notice shall be included in all
copies or substantial portions of the Software.

THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE
SOFTWARE.
```

## Dosyalar

| Bu depoda | Kaynakta (skynotify-backend) | |
|---|---|---|
| `health/readiness.go` | `internal/health/readiness.go` | uyarlama (core'un hata sayacı eklendi) |
| `health/readiness_test.go` | `internal/health/readiness_test.go` | uyarlama |
| `problem/problem.go` | `internal/apperrors/problem.go` | uyarlama (core'un `internal/handlers/problem.go`'su ile birleştirildi) |
| `problem/error.go` | `internal/apperrors/apperror.go`, `internal/apperrors/problem.go` | uyarlama |
| `problem/errors.go` | `internal/apperrors/errors.go` | kopya |
| `testkit/postgres/postgres.go` | `internal/testpostgres/postgres.go` | uyarlama (core'un ortak sunucu kipi eklendi) |
| `problem/problem_test.go` | `problem_json_test.go` | uyarlama |
| `testkit/postgres/postgres_internal_test.go` | `internal/testpostgres/postgres_test.go` | uyarlama |
| `testkit/postgres/postgres_test.go` | `internal/testpostgres/volume_test.go` | uyarlama |
| `pgmigrate/pgmigrate.go` | `internal/migrations/runner.go` (`9e7cbf195`) | uyarlama (servise özgü ad ve başlangıç doğrulaması parametre; daha yeni şemada açılış eklendi) |
| `pgmigrate/pgmigrate_test.go` | `internal/migrations/lock_test.go`, `internal/migrations/runner_test.go` (`9e7cbf195`) | uyarlama |
