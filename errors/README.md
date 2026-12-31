# Error Catalog

`planfile-io` raises standard Python `ValueError`, `OSError` (`PyIOError`), and `RuntimeError` exceptions mapped from the PyO3 extension alongside Python validation messages.

| Condition | Where emitted | Cause | Remediation |
| --- | --- | --- | --- |
| Invalid JSON/YAML payload | `src/lib.rs` (`ValueError`) | Input string cannot be parsed or serialized as JSON/YAML. | Validate payload encoding and structure before calling the native helper. |
| File read/write/shard I/O failure | `src/lib.rs` (`OSError` / `PyIOError`) | Missing file, permission error, or atomic write failure on YAML/sprint shards. | Verify path existence, directory permissions, and free disk space. |
| Invalid gateway line or digest input | `src/lib.rs` (`ValueError`), `python/planfile_io/__init__.py` | Malformed `data-plane.line/v1` record (`Expected \`type: target\``) or unhashable canonical input. | Conform input to `data-plane.line/v1` and `wellmanifest-canonical-json-v1`. |
| `ticket_index_rebuild_batch_size_invalid` | `python/planfile_io/data_plane.py` (`ValueError`) | Non-positive or invalid batch size supplied when rebuilding the pooled SQLite ticket index. | Pass a positive integer batch size. |
| Fleet discovery failure | `src/lib.rs` (`RuntimeError`) | Directory traversal failed during `discover_project_candidates`. | Check that the base directory exists and is readable. |
