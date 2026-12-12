# Versioning

TaskProbe uses `MAJOR.MINOR.PATCH` version numbers.

While the major version is `0`, minor releases may change or remove public
interfaces as the API matures. Patch releases are intended for compatible bug
fixes and documentation corrections. Once a `1.0.0` release is made, public API
changes will follow semantic versioning: breaking changes require a major
version, compatible functionality a minor version, and compatible fixes a
patch version.

The project will document deprecations before removing a public API after
`1.0.0`. Optional adapters follow the same policy for their documented public
interfaces, while framework-specific behavior is additionally bounded by each
adapter's supported dependency versions and capability declaration.
