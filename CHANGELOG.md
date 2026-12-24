# [1.3.0](https://github.com/floci-io/floci-duck/compare/1.2.0...1.3.0) (2026-12-24)


### Features

* **auth:** allow the token to be supplied from a file ([#27](https://github.com/floci-io/floci-duck/issues/27)) ([d4b9a6c](https://github.com/floci-io/floci-duck/commit/d4b9a6c91f58f86157541bd36c73e156f086d15d))

# [1.2.0](https://github.com/floci-io/floci-duck/compare/1.1.3...1.2.0) (2026-12-20)


### Features

* **query:** run a request's view definitions under the locked configuration ([#24](https://github.com/floci-io/floci-duck/issues/24)) ([edcac2a](https://github.com/floci-io/floci-duck/commit/edcac2aa20fd8536c82cf7c05e25f3740824c54e))

## [1.1.3](https://github.com/floci-io/floci-duck/compare/1.1.2...1.1.3) (2026-12-20)


### Bug Fixes

* **query:** preserve timestamp infinities and report range errors ([76b3e9b](https://github.com/floci-io/floci-duck/commit/76b3e9bdef1feda481b06ac60059ecdfb251dcd9))
* **query:** preserve UUID bits in JSON serialization ([2496010](https://github.com/floci-io/floci-duck/commit/2496010ec3f6de827e81a30bfdc6c6cae6626397))
* **query:** preserve values of duplicate result columns ([ba70f02](https://github.com/floci-io/floci-duck/commit/ba70f02a3d616c1ab2dac4ea906fe9d09a614cef))
* **query:** retain SQL names alongside unique JSON row keys ([f6562c2](https://github.com/floci-io/floci-duck/commit/f6562c2470a60e64574e67b2319b64cdf154bfda))
* **test:** propagate integration CLI failure counts ([a8ac34f](https://github.com/floci-io/floci-duck/commit/a8ac34f33d5de8137683404b7e60bd752c3da1be))

## [1.1.2](https://github.com/floci-io/floci-duck/compare/1.1.1...1.1.2) (2026-12-20)


### Bug Fixes

* **egress:** retry timed-out upstream connections before forwarding ([#28](https://github.com/floci-io/floci-duck/issues/28)) ([186822b](https://github.com/floci-io/floci-duck/commit/186822b64f9a01692ac029751eac1747891999c3))

## [1.1.1](https://github.com/floci-io/floci-duck/compare/1.1.0...1.1.1) (2026-12-16)


### Performance Improvements

* **query:** skip the zoned timestamp scan when no alias is named ([#18](https://github.com/floci-io/floci-duck/issues/18)) ([5e022df](https://github.com/floci-io/floci-duck/commit/5e022df77f4a88c4a4c7895964b0885c1dc3ea40))

# [1.1.0](https://github.com/floci-io/floci-duck/compare/1.0.0...1.1.0) (2026-12-15)


### Features

* **query:** add per-zone aliases of TIMESTAMP WITH TIME ZONE ([#16](https://github.com/floci-io/floci-duck/issues/16)) ([0b1bdb3](https://github.com/floci-io/floci-duck/commit/0b1bdb3b3569a8f6f267f50a64a85b9539af866d))

# [1.0.0](https://github.com/floci-io/floci-duck/compare/0.4.3...1.0.0) (2026-12-14)


* feat!: confine the SQL each request runs ([#17](https://github.com/floci-io/floci-duck/issues/17)) ([72298cb](https://github.com/floci-io/floci-duck/commit/72298cb49ca05a8e59891c47a1ca5ba921608058))


### BREAKING CHANGES

* sql and followup_sql must each be one statement, and only SELECT runs unless the request lists other types in allowed_statement_types (INSERT, UPDATE, DELETE, MERGE_INTO, COPY, EXPLAIN, ...). Reads outside s3:// need allowed_prefixes. Athena mode takes an s3:// output_s3_path only.

Signed-off-by: Priamo <pgermosen@gmail.com>

## [0.4.3](https://github.com/floci-io/floci-duck/compare/0.4.2...0.4.3) (2026-11-24)


### Bug Fixes

* **query:** match BigQuery on HLL precision, decimal JSON and rejections ([#13](https://github.com/floci-io/floci-duck/issues/13)) ([22f1c6b](https://github.com/floci-io/floci-duck/commit/22f1c6bc9728820e97992d3b1a91fb42e1635830))

## [0.4.2](https://github.com/floci-io/floci-duck/compare/0.4.1...0.4.2) (2026-11-23)


### Bug Fixes

* **query:** hash FARM_FINGERPRINT inputs with farmhash2 ([#12](https://github.com/floci-io/floci-duck/issues/12)) ([62b7034](https://github.com/floci-io/floci-duck/commit/62b703430964d26fda8f4f30489ccc339e32847c)), closes [seiflotfy/rust-farmhash#16](https://github.com/seiflotfy/rust-farmhash/issues/16)

## [0.4.1](https://github.com/floci-io/floci-duck/compare/0.4.0...0.4.1) (2026-11-03)


### Bug Fixes

* **ci:** install protoc for zetasketch-rs release builds ([#9](https://github.com/floci-io/floci-duck/issues/9)) ([6ee403a](https://github.com/floci-io/floci-duck/commit/6ee403a29733fa5c5969ca86d20c687dd6ea9bb1))
* **release:** keep Cargo.lock version in sync on release ([#10](https://github.com/floci-io/floci-duck/issues/10)) ([a8cf2b2](https://github.com/floci-io/floci-duck/commit/a8cf2b29cb7019c2f93a51062ffbc0d54e19d23d)), closes [#9](https://github.com/floci-io/floci-duck/issues/9)

# [0.4.0](https://github.com/floci-io/floci-duck/compare/0.3.0...0.4.0) (2026-11-01)


### Features

* **query:** add BigQuery-compatible execution helpers ([#8](https://github.com/floci-io/floci-duck/issues/8)) ([a959cd8](https://github.com/floci-io/floci-duck/commit/a959cd88f61b418f6199eccc6efc8f41b11ecf15))

# [0.3.0](https://github.com/floci-io/floci-duck/compare/0.2.0...0.3.0) (2026-09-19)


### Features

* typed results, follow-up statements and Arrow IPC for /query ([#3](https://github.com/floci-io/floci-duck/issues/3)) ([b6668aa](https://github.com/floci-io/floci-duck/commit/b6668aaefaea939390f4695cda01d5288259ba05))

# [0.2.0](https://github.com/floci-io/floci-duck/compare/0.1.5...0.2.0) (2026-05-13)


### Features

* adding query for S3Select ([c29c4ac](https://github.com/floci-io/floci-duck/commit/c29c4ac1e34452048cc0a382c909c1666ca7cb52))

## [0.1.5](https://github.com/floci-io/floci-duck/compare/0.1.4...0.1.5) (2026-04-24)


### Bug Fixes

* docker executable issue and adding correlation_id ([a888271](https://github.com/floci-io/floci-duck/commit/a888271f02be0c092b14298665e084288a1251bb))

## [0.1.4](https://github.com/floci-io/floci-duck/compare/0.1.3...0.1.4) (2026-04-24)


### Bug Fixes

* docker targetarch in wrong location ([09e0d48](https://github.com/floci-io/floci-duck/commit/09e0d4868f446c82ac9563cfae9e5a210b5a6174))

## [0.1.3](https://github.com/floci-io/floci-duck/compare/0.1.2...0.1.3) (2026-04-24)


### Bug Fixes

* docker image issue and reduce size ([e4bd72b](https://github.com/floci-io/floci-duck/commit/e4bd72b10f38ff7ebcb0f40ebe8599d9ade245d9))

## [0.1.2](https://github.com/floci-io/floci-duck/compare/v0.1.1...0.1.2) (2026-04-22)


### Bug Fixes

* updating wrong branch in semver ([f100c0f](https://github.com/floci-io/floci-duck/commit/f100c0f103925c14a91a50ba1dd90063ce615031))
* updating wrong branch in semver ([7b52cb4](https://github.com/floci-io/floci-duck/commit/7b52cb4f04dbbbad31ce42250d57fcbff9e39c66))

## [0.1.1](https://github.com/floci-io/floci-duck/compare/v0.1.0...v0.1.1) (2026-04-22)


### Bug Fixes

* updating wrong branch in semver ([4310cbe](https://github.com/floci-io/floci-duck/commit/4310cbea393b6cd1ffc0afefa832873124ddf7e4))
