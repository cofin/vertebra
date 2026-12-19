# CLI dependencies, package topology, and test suite debloat

[Root specification](../spec.md) · Both chapters own disjoint write sets and run concurrently inside Lane 5 (`wt-cli-pkg-tests`).

| Chapter | Title | Depends on | Planning | State |
| --- | --- | --- | --- | --- |
| ch01-cli-and-packaging | Remove rich/pyyaml, decouple worker boot, and fix vertebra-server packaging | None | complete | completed |
| ch02-test-suite-debloat | Prune low-signal doc/tool/AST/negative tests and consolidate monoliths | None | complete | completed |

Chapter paths follow `<chapter>/spec.md`. Each chapter owns its worksheets under `<chapter>/tasks/`.
