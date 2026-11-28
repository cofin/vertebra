# OKF v0.2 & Google Cloud Knowledge Catalog

The built-in `vertebra.agent.okf` and `vertebra.agent.knowledge_catalog` modules are deprecated. Use the [Open Knowledge Format tooling](https://github.com/open-knowledge-format/open-knowledge-format) for local bundles and [Google Cloud Data Agent Kit](https://docs.cloud.google.com/knowledge-catalog/docs/curate-context-sets-data-agent-kit) for publishing and exporting context sets.

## Compatibility release

Both `sync_bundle()` clients reject `delete_stale=True` with `ImproperConfigurationError` before making any request. Remove that argument to continue incremental sync. Use one writer per entry group and pause writes from other jobs during sync. Existing entries can be updated or skipped only when the OKF source, format and digest markers are valid and the recorded source path matches the local document. Review ownership conflicts before retrying. Explicit entry CRUD remains available during migration.

Use the [Dataplex API or Google Cloud client library](https://docs.cloud.google.com/knowledge-catalog/docs/reference/libraries) for application code that creates, reads, updates, deletes, or searches catalog entries.

## Prepare a staging bundle

1. Start with the original Markdown directory. Copy it into a staging workspace so the publisher can edit the copy.
2. For a Vertebra ZIP archive, load it with `OkfBundle.from_zip()` and call `export_directory()` into a fresh staging directory. This retains the archive's relative paths. Keep the original archive if downstream jobs rely on Vertebra's deterministic ZIP bytes.
3. If the original files are unavailable, recover the Markdown from the legacy entry group as described below.

Validate the staged bundle against its declared OKF version before publishing. Use the upstream validator for that version and resolve any discrepancies between the Vertebra profile and the portable format. Preserve the original export so you can compare document paths, Markdown content, and document counts after conversion.

## Recover Markdown from catalog entries

Use [ListEntries](https://docs.cloud.google.com/knowledge-catalog/docs/reference/rest/v1/projects.locations.entryGroups.entries/list) on the legacy entry group and follow every `nextPageToken`. Fetch each bundle entry using its full resource name with [GetEntry and `view=ALL`](https://docs.cloud.google.com/knowledge-catalog/docs/reference/rest/v1/projects.locations.entryGroups.entries/get). Select the entries belonging to the bundle you are recovering. In each response, find the `*.okf-document` aspect and collect its `data` object. This object contains `rel_path`, `markdown`, and the recorded `sha256` when available.

Pass those aspect data dictionaries to this function with an empty staging directory you control. The function checks paths and digests before writing the recovered UTF-8 Markdown.

```python
from collections.abc import Iterable, Mapping
from hashlib import sha256
from pathlib import Path, PurePosixPath, PureWindowsPath


def recover_markdown(documents: Iterable[Mapping[str, str]], staging: Path) -> int:
    """Write validated legacy aspect data to a fresh staging directory."""
    root = staging.resolve(strict=True)
    if not root.is_dir():
        raise ValueError(f"Staging path is not a directory: {root}")

    pending: dict[Path, bytes] = {}
    for document in documents:
        raw_path = document["rel_path"]
        relative = PurePosixPath(raw_path)
        if (
            relative.is_absolute()
            or PureWindowsPath(raw_path).drive
            or "\\" in raw_path
            or ".." in relative.parts
            or relative.as_posix() != raw_path
            or relative.suffix != ".md"
        ):
            raise ValueError(f"Invalid Markdown path: {raw_path!r}")

        target = (root / relative).resolve()
        if not target.is_relative_to(root) or target in pending or target.exists():
            raise ValueError(f"Unsafe or duplicate Markdown path: {raw_path!r}")

        contents = document["markdown"].encode("utf-8")
        digest = document.get("sha256")
        if digest is not None and sha256(contents).hexdigest() != digest:
            raise ValueError(f"Digest mismatch: {raw_path!r}")
        pending[target] = contents

    for target, contents in pending.items():
        target.parent.mkdir(parents=True, exist_ok=True)
        with target.open("xb") as file:
            file.write(contents)
    return len(pending)
```

Compare the recovered count and paths with your source inventory, then validate the directory as an OKF bundle.

## Preview and verify the new context set

1. Follow the [Data Agent Kit import workflow](https://docs.cloud.google.com/knowledge-catalog/docs/curate-context-sets-data-agent-kit#import-or-export-an-okf-bundle) with the staged copy. Choose a dedicated new context set and confirm the target project, location, and entry group in `catalog.yaml`. Let the first approved push create the context set.
2. Run `kcmd push --dry-run` in the initialized workspace. Check that it proposes the expected creates and zero updates or deletes. Investigate any discrepancies before publishing.
3. After publishing, use the [verification workflow](https://docs.cloud.google.com/knowledge-catalog/docs/curate-context-sets-data-agent-kit#verify-and-consume-your-context-set) to confirm that the context set can retrieve its entries. Export a fresh copy and compare the document inventory and representative content with the staging bundle before retiring the legacy group.

## OKF v0.2 Bundle Serializer

::: vertebra.agent.okf.OkfSource
    options:
      heading_level: 4
      members: false

::: vertebra.agent.okf.OkfDocument
    options:
      heading_level: 4
      members:
        - parse
        - to_markdown
        - to_bytes

::: vertebra.agent.okf.OkfBundle
    options:
      heading_level: 3
      members:
        - from_directory
        - from_zip
        - export_directory
        - export_zip
        - to_zip_bytes
        - digest
        - get

::: vertebra.agent.okf.OkfValidationError
    options:
      heading_level: 4
      members: false

## Knowledge Catalog Clients

::: vertebra.agent.knowledge_catalog.KnowledgeCatalogConfig
    options:
      heading_level: 4
      members: false

::: vertebra.agent.knowledge_catalog.CatalogEntryRecord
    options:
      heading_level: 4
      members:
        - from_dataplex_dict

::: vertebra.agent.knowledge_catalog.CatalogSyncSummary
    options:
      heading_level: 4
      members: false

::: vertebra.agent.knowledge_catalog.CatalogSyncError
    options:
      heading_level: 4
      members: false

::: vertebra.agent.knowledge_catalog.SyncKnowledgeCatalogClient
    options:
      heading_level: 3
      members:
        - get_entry_group
        - list_entry_groups
        - create_entry_group
        - resolve_context_set
        - get_entry
        - list_entries
        - create_entry
        - update_entry
        - delete_entry
        - sync_bundle
        - search_entries

::: vertebra.agent.knowledge_catalog.AsyncKnowledgeCatalogClient
    options:
      heading_level: 3
      members:
        - get_entry_group
        - list_entry_groups
        - create_entry_group
        - resolve_context_set
        - get_entry
        - list_entries
        - create_entry
        - update_entry
        - delete_entry
        - sync_bundle
        - search_entries
