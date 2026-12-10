# Couchbase Python SDK Autogen Tools

This package contains the next-generation code generation tools for the Couchbase Python SDK. It is designed to be extensible and modular, supporting the generation of C++ bindings, options classes, and more.

## Architecture

The package is organized into several key components:

- **`cli.py`**: The main entry point using [Click](https://click.palletsprojects.com/).
- **`commands/`**: Contains Click command groups. Each command group (e.g., `bindings`) has its own file.
- **`core/`**: Contains the heavy lifting logic. Modules here are designed to be used as libraries.
  - `cpp_type_parser.py`: Uses Clang's Python bindings to parse C++ core headers.
  - `binding_builder.py`: Maps C++ types to Python-friendly binding models.
  - `generate_binding_files.py`: Orchestrates the rendering of Jinja2 templates.
- **`config/`**: YAML configuration files defining the generation schema.
- **`templates/`**: Jinja2 templates for the generated C++ and Python files.

## C++ Binding Generation

The `bindings` command automates the alignment between the C++ core and the Python C-API. It parses the C++ request/response structures and generates:

1.  `operations_autogen.hxx`: Template specializations for `py_to_cbpp_t`.
2.  `cpp_core_types_autogen.hxx`: Core structure conversions.
3.  `cpp_core_enums_autogen.hxx`: Enum conversion macros.
4.  `pycbc_core.pyi`: Python type stubs for the core connection object.
5.  `binding_cpp_types.py`: Python `TypedDict` definitions mirroring C++ structs.

### Configuration (`config/bindings.yaml`)

The generation is driven by `bindings.yaml`. You can add new operations or types by modifying the appropriate sections:

- `key_value`: Operations in the KV namespace.
- `management`: Cluster, Bucket, and Collection management operations.
- `cpp_core_types`: Generic structs that need conversion logic.
- `cpp_core_variants`: `std::variant` types that need a tagged-union converter.
- `cpp_core_enums`: Enums that need conversion logic.

### std::variant fields (`cpp_core_variants`)

`to_py` on a `std::variant` can dispatch on the active index, but `from_py` cannot: a Python dict
carries no discriminator, so the generic converter in `src/cpp_types.hxx` raises at runtime rather
than guessing. Registering the variant under `cpp_core_variants` generates a real converter instead:

```yaml
cpp_core_variants:
  - core_struct: couchbase::core::management::eventing::function_url_binding
    field: auth
    header_file: "core/management/eventing_function.hxx"
    discriminator: auth_type
    alternatives:
      - tag: basic
        core_struct: couchbase::core::management::eventing::function_url_auth_basic
```

Python sends the alternative's fields and a `discriminator` key holding its tag as one flat dict,
and the generated `from_py` dispatches on that tag. `to_py` writes the same tag back. The
discriminator is added to each alternative's `TypedDict` as a `Literal`, and has no C++ counterpart.

The alternatives are read out of the header and cross-checked against the config, so an alternative
added or renamed in the core fails generation rather than silently dropping. Every alternative must
also be registered under `cpp_core_types`; `std::monostate` needs no tag, since it is what an absent
or `None` value converts to.

Alternatives whose C++ type is a primitive cannot be tagged this way, since the tag needs a dict to
live in. Those still go through the generic `to_py`, which is enough for response-only variants.

#### Addressing the variant

An entry addresses the variant in one of two ways, and needs exactly one of them:

| Key(s) | Addresses |
|---|---|
| `core_struct` + `field` | a `std::variant` declared inline on a struct field, as above |
| `core_type` | a variant behind a `using X = std::variant<...>` alias |

Every other key is the same in both forms. They differ only in how the variant is located; the
generated converter is the same either way, since it specializes on the expanded
`std::variant<...>` and C++ aliases are transparent.

#### Coverage check

Nothing forces a `std::variant` field to be registered, so generation ends with a pass over every
field that becomes an `extract_field`/`add_field` call. A variant with no `cpp_core_variants` entry
falls into one of two cases:

- **At least one alternative is registered under `cpp_core_types`.** It could be tagged, so the
  missing entry fails generation. Left alone it would compile and then raise the first time Python
  converts it, so a variant field arriving from the core cannot reach a build unregistered.
- **No alternative is registered** (primitives, `std::monostate`). There is nowhere to put a tag, so
  the generic converter is the only option. The generated call site is annotated to say so.

The two cases are told apart from the parsed alternatives, so neither needs a config key.

## Post-Processing (formatting & churn)

`bindings generate` renders unformatted output, so the committed files are whatever the repo's
pre-commit fixers turn that output into. Generation therefore finishes with three extra steps:

1. **Format** - runs `pre-commit run --files <generated files>`. Scoped with `--files` so nothing
   outside the generated set is touched and unrelated lint failures cannot block generation.
2. **Stamp** - sets each generated section's `Content-Hash` to the MD5 of its body as formatted,
   which is the body as committed.
3. **Restore unchanged** - every generated file whose only delta against `HEAD` is the
   `Generated-On` line is restored, so a regeneration that changes nothing leaves a clean
   `git status`.

The restore is safe by construction: a file is only restored when its content is byte-identical
to `HEAD` once that line is removed, so real changes - including hand-edits - can never be
discarded.

Opt out with `--no-format` and `--no-restore-unchanged`. If generation and formatting were done
by hand, run the same tail on its own:

```bash
python -m tools.autogen bindings tidy
```

`tidy` restamps only the sections whose body still matches its hash before formatting, so it
accepts the formatter's changes but not a hand edit.

## Generated Sections Are Not Edited by Hand

Everything between `AUTOGENERATED ... START` and `END` markers is replaced on the next
`bindings generate`, so code added there by hand is lost. The `autogen-sections` pre-commit hook
fails when a body no longer matches its `Content-Hash`. It reads files only, so it needs neither
libclang nor the C++ headers:

```bash
python -m tools.autogen sections check
```

When it fails, change the template or `bindings.yaml` and regenerate, or move the hand-written
code outside the markers: a function above the section, or a fixed entry in the template (as
`pycbc_kv_range_scan` and `pycbc_query_stream` are in `pycbc_connection.cxx.jinja2`).

## Debugging a Struct

When a generated binding looks wrong or empty, inspect exactly what the libclang pass sees for
one struct (or a list of them). This renders nothing and writes no files:

```bash
# everything a single header yields
python -m tools.autogen bindings inspect --header core/operations/document_query.hxx

# a single struct, defining header located automatically
python -m tools.autogen bindings inspect --type couchbase::core::operations::query_request

# several at once, as JSON
python -m tools.autogen bindings inspect --type query_request --type analytics_request --as-json
```

`--type` accepts a fully-qualified name, a leaf name, or a substring. Add `--no-resolve` to skip
C++/Python type mapping and see only the parsed canonical types.

A configured struct that parses to **zero fields** aborts generation rather than silently
emitting an empty binding. If the C++ struct genuinely has no fields (an empty tag type used as
a `std::variant` alternative, for example), set `allow_empty_fields: true` on its
`cpp_core_types` entry.

## Extensibility

To add a new generation command:

1.  Create a new logic module in `core/` (if needed).
2.  Create a new command file in `commands/`.
3.  Register the new command group in `cli.py`.

## Version Compatibility (System LLVM vs. Pip Clang)

The `bindings` command uses the `clang` Python package, which relies on the system's `libclang`.

**Important**: If your pip-installed `clang` package version is newer than your system's LLVM version, you may encounter `libclang` loading errors or parsing failures.

The tool performs an automatic check and will display a warning if a potential mismatch is detected. To resolve this:
- **Upgrade LLVM**: On macOS, run `brew upgrade llvm`.
- **Match Pip Package**: Install a version of the pip package that matches your system LLVM major version:
  ```bash
  pip install clang==$(llvm-config --version | cut -d. -f1).0.0
  ```

## Environment Configuration

The tool attempts to auto-locate LLVM and system headers on macOS. If your environment is non-standard, use the following flags:

- `--llvm-version`: Version string (e.g., `18`).
- `--llvm-includedir`: Path to LLVM includes.
- `--llvm-libdir`: Path to `libclang.dylib`.
- `--system-headers`: Path to system SDK (e.g., output of `xcrun --show-sdk-path`).
