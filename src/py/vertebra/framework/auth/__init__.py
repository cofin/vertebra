"""Optional browser and native application authentication helpers."""

from vertebra.framework.auth.associations import (
    AndroidAppAssociation,
    AppAssociations,
    AppleAppAssociation,
    mount_app_associations,
)

__all__ = (
    "AndroidAppAssociation",
    "AppAssociations",
    "AppleAppAssociation",
    "mount_app_associations",
)
