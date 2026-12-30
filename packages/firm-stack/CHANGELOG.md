# Changelog — firm-stack

All notable changes to `firm-stack` are documented here.
Format: [Keep a Changelog](https://keepachangelog.com/en/1.1.0/); this project adheres to
[Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [1.4.0] - 2026-12-30

- Upgrade selected extras together to keep S3 and dashboard APIs compatible.

## [1.3.0] - 2026-12-21

### Fixed

- Upgrade selected extras together so existing installations receive the S3 adapters.

### Added

- `firm-stack[audit-s3]` and `[s3]` install the optional audit S3 SDK.
  Combine `s3` with the desired modules or use `[all]`. S3 backends remain alpha.

## [1.2.0] - 2026-12-03

### Changed

- Every extra now requires the new module releases: `firm-queue~=1.1`, `firm-cache~=1.2`,
  `firm-channel~=1.1`, `firm-audit~=1.1` and `firm-ui~=1.1`. In particular `firm-stack[encryption]`
  and `firm-stack[all]` now deliver AES-256-GCM cache encryption and the `msgpack>=1.2.3` security fix.

## [1.1.0] - 2026-07-28

### Changed

- `firm-stack[cache]`, `[encryption]`, `[msgpack]` and `[all]` now require **`firm-cache~=1.1`**,
  so they deliver the `MsgpackCoder` that `firm-stack[msgpack]` advertises. Raising the floor is
  what makes `pip install -U firm-stack` actually move an installed `firm-cache` along: pip
  upgrades a dependency only when the new release requires it.
- Every other pin is widened from `~=1.0.0` to `~=1.0`. The old form (`==1.0.*`) made this package
  and a module's next minor uninstallable together — a resolver conflict rather than a missed
  upgrade. See `docs/testing-and-contributing.md` § Cross-package pins.

## [1.0.0] - 2026-07-23

First stable release: the PyPI classifier moves to **Production/Stable** and the
inter-package pins to `~=1.0.0`.

### Changed

- Extras now pin the firm modules at `~=1.0.0` for the coordinated 1.0 release. No functional
  changes to the meta-package itself.

## [0.1.0] - 2026-07-07

### Added

- Initial release: interim meta-package that installs the firm modules you pick via extras —
  `firm-stack[queue]`, `[cache]`, `[channel]`, `[audit]`, `[ui]`, or `[all]`. Stands in for the
  `firm` meta-package while its PyPI name transfer is pending, and stays as a compatible alias
  afterwards.

[Unreleased]: https://github.com/h11t-labs/firm/compare/v1.3.0...HEAD
[1.3.0]: https://github.com/h11t-labs/firm/compare/firm-stack-v1.2.0...v1.3.0
[1.2.0]: https://github.com/h11t-labs/firm/releases/tag/firm-stack-v1.2.0
[1.0.0]: https://github.com/h11t-labs/firm/compare/firm-stack-v0.1.0...firm-stack-v1.0.0
[0.1.0]: https://github.com/h11t-labs/firm/releases/tag/firm-stack-v0.1.0
