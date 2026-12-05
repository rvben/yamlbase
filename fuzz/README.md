# Fuzz testing

cargo-fuzz harnesses for yamlbase's own input handling.

| Target | Input | What it exercises |
|--------|-------|-------------------|
| `sql`  | SQL text | Parsing in the PostgreSQL, MySQL and generic dialects, then running every statement that parses through `QueryExecutor` against a small fixed database |
| `yaml` | A database file | `parse_yaml_database_str`: YAML deserialization, column type definitions, value conversion and row validation |

Errors are expected for most inputs. A panic, crash or hang is a finding.

## Prerequisites

```bash
rustup toolchain install nightly --profile minimal
cargo install cargo-fuzz
```

## Running

```bash
make fuzz                 # both targets, 60 seconds each
make fuzz FUZZ_TIME=600   # longer runs
```

`make fuzz` passes `--target` for the host explicitly, because cargo-fuzz
otherwise builds for the triple cargo-fuzz itself was built for. If your
toolchain manager ignores `+nightly`, override the cargo command, for
example `make fuzz FUZZ_CARGO="mise x rust@nightly -- cargo"`.

A run that fuzzed ends with `Done N runs in S second(s)`. A green exit
without that line means the harness never ran.

## Seeds and corpus

- `sql` starts from `fuzz/seeds/sql/`, one query per file, written against
  the harness's fixture tables (`users`, `orders`).
- `yaml` starts from `examples/`, the example database files.

New interesting inputs are written to `fuzz/corpus/<target>/`, which is
not committed. Without seeds the YAML fuzzer rarely produces a table with
rows, so row loading goes untested: keep the seeds.

## Crashes

Crashing inputs are saved in `fuzz/artifacts/<target>/`. To reproduce or
minimize one:

```bash
cargo +nightly fuzz run --target "$(rustc -vV | sed -n 's/^host: //p')" yaml fuzz/artifacts/yaml/crash-<hash>
cargo +nightly fuzz tmin --target "$(rustc -vV | sed -n 's/^host: //p')" yaml fuzz/artifacts/yaml/crash-<hash>
```

Turn a fixed crash into a regression test next to the code it hit.
