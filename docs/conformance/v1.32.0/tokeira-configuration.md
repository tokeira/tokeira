# Tokeira configuration for the Temporal v1.32.0 target

## External Nexus operations

Set `policy.nexus_completion.callback_url_template` to a frontend address the
external handler can reach. Without it, all external starts wait for configuration,
including synchronous calls. The publisher retries with backoff until the operation
can start, times out or is cancelled. Worker and system endpoints use
`temporal://system` independently of this setting.

```toml
[policy.nexus_completion]
callback_url_template = "https://frontend.example/namespaces/{{.NamespaceName}}/nexus/callback"
```

For namespace `demo`, the example sends
`https://frontend.example/namespaces/demo/nexus/callback`. Only `{{.NamespaceName}}`
and `{{.NamespaceID}}` expand. An unknown or unfinished expression prevents
startup. Restart the server after setting the template. Both
[Temporal callback settings](temporal-configuration.md) map to this field.

## Visibility queries

Temporal server v1.32.0 defaults `system.visibilityEnableUnifiedQueryConverter` to
`true` (`common/dynamicconfig/constants.go:96-101 @ v1.32.0`). The v1.31.0 default
is `false` (`common/dynamicconfig/constants.go:95-100 @ v1.31.0`).

Tokeira uses the unified converter with an empty configuration. The value is a
[pinned behavioral constant](temporal-configuration.md) with no production setting
or conformance override. For example, `GROUP BY TemporalNamespaceDivision` counts
workflows in each division and returns the empty string for the default division.
