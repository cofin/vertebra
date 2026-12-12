# ch10-python-removals Planner Notes

## Files Written

- `.agents/bundles/specs/perf-headroom/chapters/ch10-python-removals/spec.md`
- `tasks/t01-guard-native-coro.md`
- `tasks/t02-scalar-query-converter.md`
- `tasks/t03-build-mount-adapters.md`
- `tasks/t04-native-special-return.md`
- `tasks/t05-exception-context-overrides.md`
- `tasks/t06-dispatch-knowledge.md`
- `tasks/t07-runner-knowledge.md`

## Task Summaries

| Task | Summary | Depends on | Estimated lines |
| --- | --- | --- | --- |
| t01 | Remove `_guard_native_coro` from `_responses.py`; confirm ch04:t06 dropped the future import | none | 20 |
| t02 | Remove `scalar_query_converter` and the `parse_lenient_bool_query` helper it alone uses; drop the future import | none | 35 |
| t03 | Remove `_build_mount_adapters`; its three tests call `_instantiate_mount_runners`; drop the future import from `_mounts.py` and quote its 5 evaluated annotations | none | 35 |
| t04 | Remove `_try_submit_native_special_return`; list the four Rust-resolved names in `_dispatch.__all__`; delete the direct-call test | none | 85 |
| t05 | Remove `ExceptionDispatchContext.with_overrides`; the test builds the context with the constructor; drop the future import from both files | none | 85 |
| t06 | Update three dispatch knowledge chapters | t01, t03, t05 | 40 |
| t07 | Replace `_build_mount_adapters` in two runner architecture chapters | t03 | 10 |

## Root Spec Issues

None. The root Requirements, Non-Goals, chapter check row, and the chapter index row agree with this chapter.

## Open Questions

None
