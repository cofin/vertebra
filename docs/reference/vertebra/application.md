# Application & Routing

The `Vertebra` application class and the `Controller`, `Router`, and `Route`
routing primitives defined in `vertebra.framework._app` and
`vertebra.framework._router`.

::: vertebra.framework._app.Vertebra
    options:
      heading_level: 3
      separate_signature: false
      summary: false
      members:
        - route
        - get
        - post
        - put
        - delete
        - patch
        - head
        - options
        - add_route
        - register
        - route_reverse
        - mount
        - call_procedure
        - lifespan
        - on_startup
        - on_shutdown
        - startup
        - shutdown
        - enable_docs
        - extend_dependencies
        - publish_discovery_document

::: vertebra.framework._app.HandlerInfo
    options:
      heading_level: 4
      members: false
      summary: false

::: vertebra.framework._router.Controller
    options:
      heading_level: 3
      separate_signature: false
      summary: false
      members:
        - get_routes
        - get_procedures

::: vertebra.framework._router.Router
    options:
      heading_level: 3
      separate_signature: false
      summary: false
      members:
        - register

::: vertebra.framework._router.Route
    options:
      heading_level: 3
      separate_signature: false
      summary: false
      members:
        - reverse
        - with_prefix
        - with_context
