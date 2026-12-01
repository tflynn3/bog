module bog

go 1.27

require github.com/klauspost/compress v1.20.5

// Use the same codec source in vendor mode and offline -mod=readonly builds.
replace github.com/klauspost/compress v1.20.5 => ./vendor/github.com/klauspost/compress
