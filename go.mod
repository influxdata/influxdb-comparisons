module github.com/influxdata/influxdb-comparisons

// The go directive is the minimum Go version required to build this module
// and the toolchain directive is the recommended Go version.
//
// CI (.github/workflows/build.yml) builds with the toolchain version (or the
// go version when there is no toolchain directive) and with the latest patch
// release of the previous Go minor version, which must satisfy the go
// directive or CI fails. To upgrade Go, set the toolchain directive to the
// latest Go release (e.g. go1.N.M) and the go directive to the previous
// minor's .0 release (e.g. 1.N-1.0).
go 1.26.0

toolchain go1.27.4

require (
	github.com/gocql/gocql v1.0.0
	github.com/golang/protobuf v1.5.2
	github.com/google/flatbuffers v1.12.0
	github.com/jackc/pgx/v4 v4.18.2
	github.com/kisielk/og-rek v1.2.0
	github.com/klauspost/compress v1.18.7
	github.com/pelletier/go-toml v1.9.0
	github.com/pkg/errors v0.9.1
	github.com/pkg/profile v1.6.0
	github.com/stretchr/testify v1.8.1
	github.com/valyala/fasthttp v1.34.0
	go.mongodb.org/mongo-driver v1.17.7
)

require (
	github.com/andybalholm/brotli v1.0.4 // indirect
	github.com/davecgh/go-spew v1.1.1 // indirect
	github.com/gofrs/uuid v4.2.0+incompatible // indirect
	github.com/golang/snappy v0.0.4 // indirect
	github.com/hailocab/go-hostpool v0.0.0-20160125115350-e80d13ce29ed // indirect
	github.com/jackc/chunkreader/v2 v2.0.1 // indirect
	github.com/jackc/pgconn v1.14.3 // indirect
	github.com/jackc/pgio v1.0.0 // indirect
	github.com/jackc/pgpassfile v1.0.0 // indirect
	github.com/jackc/pgproto3/v2 v2.3.3 // indirect
	github.com/jackc/pgservicefile v0.0.0-20221227161230-091c0ba34f0a // indirect
	github.com/jackc/pgtype v1.14.0 // indirect
	github.com/jackc/puddle v1.3.0 // indirect
	github.com/lib/pq v1.10.4 // indirect
	github.com/montanaflynn/stats v0.7.1 // indirect
	github.com/pmezard/go-difflib v1.0.0 // indirect
	github.com/shopspring/decimal v1.3.1 // indirect
	github.com/valyala/bytebufferpool v1.0.0 // indirect
	github.com/valyala/tcplisten v1.0.0 // indirect
	github.com/xdg-go/pbkdf2 v1.0.0 // indirect
	github.com/xdg-go/scram v1.1.2 // indirect
	github.com/xdg-go/stringprep v1.0.4 // indirect
	github.com/youmark/pkcs8 v0.0.0-20240726163527-a2c0da244d78 // indirect
	golang.org/x/crypto v0.52.0 // indirect
	golang.org/x/sync v0.20.0 // indirect
	golang.org/x/sys v0.45.0 // indirect
	golang.org/x/text v0.37.0 // indirect
	google.golang.org/protobuf v1.33.0 // indirect
	gopkg.in/inf.v0 v0.9.1 // indirect
	gopkg.in/yaml.v3 v3.0.1 // indirect
)
