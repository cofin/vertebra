# WebAssembly Sandbox & Supervisor

`WASMPluginHost` runs fuel- and memory-bounded WASI plugins. `vertebra.supervisor` launches and supervises the server's multi-worker OS processes.

## WebAssembly Sandbox

::: vertebra.wasm.WASMSandboxPolicy
    options:
      heading_level: 4
      members: false

::: vertebra.wasm.WASMModuleConfig
    options:
      heading_level: 4
      members: false

::: vertebra.wasm.WASMExecutionError
    options:
      heading_level: 4
      members: false

::: vertebra.wasm.WASMPluginHost
    options:
      heading_level: 3

## Process Supervisor

::: vertebra.supervisor.EmbeddedPythonRuntime
    options:
      heading_level: 4

::: vertebra.supervisor.run_supervisor
    options:
      heading_level: 4

::: vertebra.supervisor.build_server_command
    options:
      heading_level: 4

::: vertebra.supervisor.find_server_binary
    options:
      heading_level: 4

::: vertebra.supervisor.find_repo_root
    options:
      heading_level: 4

::: vertebra.supervisor.worker_main
    options:
      heading_level: 4
