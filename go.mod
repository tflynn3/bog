module bog

go 1.27

require github.com/klauspost/compress v1.20.5

// The offline verifier builds with -mod=readonly, which bypasses vendor/.
replace github.com/klauspost/compress v1.20.5 => ./internal/checkpoint/third_party/klauspost-compress
