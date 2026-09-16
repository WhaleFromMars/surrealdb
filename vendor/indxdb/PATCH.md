# Local patch to indxdb 0.12.0

Upstream opens a native IndexedDB transaction for each uncached key read. This
patch reduces that overhead for browser bulk imports. The workspace uses a direct
path dependency so consumers of this Git fork inherit the patched adapter.

- Read-ahead: 64 key/value pairs per page, at most eight pages per transaction.
- Forward scans: paired `getAllKeys` / `getAll` requests using `futures`.
- Writes: batches of 256 puts within one atomic native transaction.

Browser regression tests verify that 130 sequential reads use at most three native
transactions (upstream would use 130), and 1,024 writes commit in one transaction.
They also cover cache eviction, write-buffer precedence, conditional writes,
savepoint rollback, cancellation and forward scans. No timing benchmark isolates
this patch from application-level import optimizations.

The write buffer takes precedence over cached reads. Read pages live only for the
logical transaction; this does not provide cross-tab snapshot isolation.

Run `cargo test -p indxdb --test browser --target wasm32-unknown-unknown --no-run`,
then run the resulting `.wasm` with `wasm-bindgen-test-runner` 0.2.126 in a browser.
Native tests do not exercise IndexedDB.

Review when upgrading SurrealDB or indxdb; remove once upstream provides equivalent
tested behaviour.

Source: crates.io `indxdb` 0.12.0, Apache-2.0,
<https://github.com/surrealdb/indxdb>. Package SHA-256:
`7835f5cf2250500e7c878a6694fdffb9d25cd466608668fb822bdc09bc81110c`.
