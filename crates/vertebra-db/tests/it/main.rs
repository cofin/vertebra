//! Consolidated integration test binary for `vertebra-db`.

#[cfg(feature = "arrow-ffi")]
mod arrow_ffi;
#[cfg(feature = "arrow-shm")]
mod arrow_shm_stream;
#[cfg(all(feature = "arrow-shm", feature = "arrow-ffi"))]
mod arrow_slab_ring;
#[cfg(feature = "arrow-ffi")]
mod arrow_wire;
#[cfg(feature = "broker")]
mod broker_engine_capsule;
#[cfg(feature = "gcp")]
mod gcp_credentials;
#[cfg(feature = "codecs-pg")]
mod postgres_vector;
