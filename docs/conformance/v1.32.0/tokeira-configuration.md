# Tokeira configuration for the Temporal v1.32.0 target

## Visibility queries

Temporal server v1.32.0 defaults `system.visibilityEnableUnifiedQueryConverter` to
`true` (`common/dynamicconfig/constants.go:96-101 @ v1.32.0`). The v1.31.0 default
is `false` (`common/dynamicconfig/constants.go:95-100 @ v1.31.0`).

Tokeira uses the unified converter with an empty configuration. The value is a
[pinned behavioral constant](temporal-configuration.md) with no production setting
or conformance override. For example, `GROUP BY TemporalNamespaceDivision` counts
workflows in each division and returns the empty string for the default division.
