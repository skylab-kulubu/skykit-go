module github.com/skylab-kulubu/skykit-go/pgmigrate

go 1.27.0

toolchain go1.27.4

require (
	github.com/golang-migrate/migrate/v4 v4.20.1
	github.com/jackc/pgx/v5 v5.13.0
	github.com/skylab-kulubu/skykit-go v0.5.0
)

require (
	github.com/jackc/pgpassfile v1.0.0 // indirect
	github.com/jackc/pgservicefile v0.0.0-20240606120523-5a60cdf6a761 // indirect
	github.com/jackc/puddle/v2 v2.2.3 // indirect
	github.com/lib/pq v1.10.9 // indirect
	golang.org/x/sync v0.25.0 // indirect
	golang.org/x/text v0.44.0 // indirect
)

// In this repository the tests use its own testkit/postgres; a service's
// build ignores this line and takes the version required above (or newer).
replace github.com/skylab-kulubu/skykit-go => ../
