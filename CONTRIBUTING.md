# Contributing

Before opening a pull request, make sure all of the following pass:

```sh
cargo fmt --all --check
cargo clippy --workspace --all-targets --locked -- -D warnings
cargo test --workspace --locked
cargo deny check
scripts/check-spdx.sh && scripts/check-public.sh
```

Guidelines:

- Commit messages are a single line in the imperative mood, with no body.
- Every `*.rs` file starts with `// SPDX-License-Identifier: AGPL-3.0-or-later`.
- Code, comments and documentation are written in English.
- Never commit secrets, personal paths or internal domains; use `example.org`
  in examples.
- By contributing you agree that your work is licensed under AGPL-3.0-or-later.
