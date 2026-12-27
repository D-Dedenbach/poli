# Interface Contracts

| Contract | Owner (provider) | Consumer | Carries |
|----------|------------------|----------|---------|
| [raw.toml](raw.toml) | ingestion | transform | `raw.*` tables loaded by dlt |
| [pdf.toml](pdf.toml) | ingestion | transform | `pdf.*` extraction tables |
| [marts.toml](marts.toml) | transform | api | `dev.app_poll_outcome` |
| [polls-api.toml](polls-api.toml) | api | webapp | `GET /polls/latest` |

Also: [components-manifest.md](components-manifest.md) and [workspace-cli.md](workspace-cli.md) for the root coordination view.

The files here are the version 1.0 design. After migration the canonical copy is `contracts/<name>.toml` in the provider repository, and each consumer keeps its copy in `contracts/consumed/<name>.toml`.

## Compatibility rule

A consumer copy is compatible with the provider file when:

1. the major versions are equal,
2. the provider minor version is at least the consumer minor version, and
3. every table/field the consumer lists exists in the provider file with the same type.

## Changing a contract

1. Open a pull request in the provider repository that changes the contract and the code together.
2. Added table or field: bump minor. Removed, renamed or retyped: bump major.
3. For a minor change, consumers update their copy when they need the new field.
4. For a major change, prepare the consumer pull requests first, then update all pins in `components.toml` in one root commit after `workspace.py check` passes.

## Not covered

- `GET /votes/{actor_id}` queries a table that does not exist. It moves unchanged and has no contract.
- Classifier tables (`dev.stg_case_cat_zeroshot`, `dev.stg_case_scores_raw`) are internal to `transform`.
