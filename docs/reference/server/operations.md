# Cgroups, z-pages, graceful drain, and GIL audit

`vertebra.server.platform` reads container quotas, serves diagnostic pages, and drains traffic on shutdown. `GilAuditReport` records GIL state on free-threaded Python.

::: vertebra.server.platform.CgroupQuota
    options:
      heading_level: 3

::: vertebra.server.platform.SHMAllocationPolicy
    options:
      heading_level: 3

::: vertebra.server.platform.LameDuckController
    options:
      heading_level: 4
      members: false

::: vertebra.server.platform.ZPagesConfig
    options:
      heading_level: 4
      members: false

::: vertebra.server.platform.ZPagesPlugin
    options:
      heading_level: 4
      members: false

::: vertebra.server.platform.ZPagesRegistry
    options:
      heading_level: 4
      members: false

::: vertebra.server.gil_audit.GilAuditReport
    options:
      heading_level: 4
      members: false
