//! PyO3 bindings for `vertebra-db` cloud database dialers.

use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use pyo3::types::PyBytes;
use vertebra_db::dialer::{
    AlloyDbDialer as RsAlloyDbDialer, AuthType, AwsAuroraDsqlDialer as RsAwsAuroraDsqlDialer,
    AwsRdsDialer as RsAwsRdsDialer, AzureEntraDialer as RsAzureEntraDialer,
    CloudSqlDialer as RsCloudSqlDialer, IpType, aws_rds_root_ca_pem as rs_aws_rds_root_ca_pem,
};

/// Zero-sidecar Google Cloud SQL (`:3307`) mTLS dialer.
#[pyclass(name = "CloudSQLDialer", frozen, immutable_type, from_py_object)]
#[derive(Clone, Debug)]
pub struct CloudSQLDialer {
    inner: RsCloudSqlDialer,
}

#[pymethods]
impl CloudSQLDialer {
    #[new]
    #[pyo3(signature = (instance_uri, ip_type="PUBLIC", iam_auth=true))]
    pub fn new(instance_uri: &str, ip_type: &str, iam_auth: bool) -> PyResult<Self> {
        let parsed_ip = IpType::parse(ip_type).map_err(PyValueError::new_err)?;
        let auth = if iam_auth {
            AuthType::Iam
        } else {
            AuthType::Password
        };
        let inner =
            RsCloudSqlDialer::new(instance_uri, parsed_ip, auth).map_err(PyValueError::new_err)?;
        Ok(Self { inner })
    }

    #[getter]
    pub fn admin_api_path(&self) -> String {
        self.inner.admin_api_path()
    }

    #[getter]
    pub fn server_port(&self) -> u16 {
        self.inner.server_port
    }

    #[getter]
    pub fn project(&self) -> String {
        self.inner.uri.project.clone()
    }

    #[getter]
    pub fn region(&self) -> String {
        self.inner.uri.region.clone()
    }

    #[getter]
    pub fn instance(&self) -> String {
        self.inner.uri.instance.clone()
    }

    #[getter]
    pub fn expected_server_cn(&self) -> String {
        self.inner.uri.expected_server_cn()
    }

    pub fn generate_ephemeral_keypair(&self, py: Python<'_>) -> PyResult<(String, String)> {
        let dialer = self.inner.clone();
        py.detach(move || dialer.generate_ephemeral_keypair())
            .map_err(pyo3::exceptions::PyRuntimeError::new_err)
    }
}

/// Zero-sidecar Google Cloud AlloyDB (`:5433`) mTLS and `MetadataExchangeRequest` dialer.
#[pyclass(name = "AlloyDBDialer", frozen, immutable_type, from_py_object)]
#[derive(Clone, Debug)]
pub struct AlloyDBDialer {
    inner: RsAlloyDbDialer,
}

#[pymethods]
impl AlloyDBDialer {
    #[new]
    #[pyo3(signature = (cluster_uri, ip_type="PRIVATE", iam_auth=true))]
    pub fn new(cluster_uri: &str, ip_type: &str, iam_auth: bool) -> PyResult<Self> {
        let parsed_ip = IpType::parse(ip_type).map_err(PyValueError::new_err)?;
        let auth = if iam_auth {
            AuthType::Iam
        } else {
            AuthType::Password
        };
        let inner =
            RsAlloyDbDialer::new(cluster_uri, parsed_ip, auth).map_err(PyValueError::new_err)?;
        Ok(Self { inner })
    }

    #[getter]
    pub fn server_port(&self) -> u16 {
        self.inner.server_port
    }

    #[getter]
    pub fn admin_api_path(&self) -> String {
        self.inner.uri.admin_api_path()
    }

    #[getter]
    pub fn project(&self) -> String {
        self.inner.uri.project.clone()
    }

    #[getter]
    pub fn location(&self) -> String {
        self.inner.uri.location.clone()
    }

    #[getter]
    pub fn cluster(&self) -> String {
        self.inner.uri.cluster.clone()
    }

    #[getter]
    pub fn instance(&self) -> String {
        self.inner.uri.instance.clone()
    }

    #[pyo3(signature = (user_agent="vertebra-db/0.1", token=""))]
    pub fn encode_metadata_exchange<'py>(
        &self,
        py: Python<'py>,
        user_agent: &str,
        token: &str,
    ) -> PyResult<Bound<'py, PyBytes>> {
        let bytes = self.inner.encode_metadata_exchange(user_agent, token);
        PyBytes::new_with(py, bytes.len(), |buf| {
            buf.copy_from_slice(&bytes);
            Ok(())
        })
    }
}

fn validate_optional_port(port: Option<i64>, label: &str) -> PyResult<Option<u16>> {
    match port {
        Some(raw) => {
            if !(1..=i64::from(u16::MAX)).contains(&raw) {
                return Err(PyValueError::new_err(format!(
                    "{label} port must be between 1 and 65535, got {raw}"
                )));
            }
            Ok(Some(raw as u16))
        }
        None => Ok(None),
    }
}

fn validate_ttl_seconds(ttl_seconds: i64, label: &str) -> PyResult<u32> {
    if !(1..=i64::from(u32::MAX)).contains(&ttl_seconds) {
        return Err(PyValueError::new_err(format!(
            "{label} ttl_seconds must be a positive integer, got {ttl_seconds}"
        )));
    }
    Ok(ttl_seconds as u32)
}

/// Native AWS RDS, Aurora, and RDS Proxy IAM (`rds-db`) and TLS dialer.
#[pyclass(name = "AwsRdsDialer", frozen, immutable_type, from_py_object)]
#[derive(Clone, Debug)]
pub struct AwsRdsDialer {
    inner: RsAwsRdsDialer,
}

#[pymethods]
impl AwsRdsDialer {
    #[new]
    #[pyo3(signature = (endpoint_host, port=None, region=None, username="postgres"))]
    pub fn new(
        endpoint_host: &str,
        port: Option<i64>,
        region: Option<&str>,
        username: &str,
    ) -> PyResult<Self> {
        let parsed_port = validate_optional_port(port, "AWS RDS")?;
        let inner = RsAwsRdsDialer::new(endpoint_host, parsed_port, region, username)
            .map_err(PyValueError::new_err)?;
        Ok(Self { inner })
    }

    #[getter]
    pub fn endpoint_host(&self) -> String {
        self.inner.endpoint_host.clone()
    }

    #[getter]
    pub fn port(&self) -> u16 {
        self.inner.server_port
    }

    #[getter]
    pub fn server_port(&self) -> u16 {
        self.inner.server_port
    }

    #[getter]
    pub fn region(&self) -> String {
        self.inner.region.clone()
    }

    #[getter]
    pub fn username(&self) -> String {
        self.inner.username.clone()
    }

    #[getter]
    pub fn identifier(&self) -> Option<String> {
        self.inner.identifier.clone()
    }

    #[getter]
    pub fn cluster_or_proxy(&self) -> Option<String> {
        self.inner.cluster_or_proxy.clone()
    }

    #[getter]
    pub fn is_cluster_endpoint(&self) -> bool {
        self.inner.is_cluster_endpoint
    }

    #[getter]
    pub fn is_proxy_endpoint(&self) -> bool {
        self.inner.is_proxy_endpoint
    }

    #[getter]
    pub fn ca_pem(&self) -> &'static str {
        self.inner.ca_pem()
    }

    #[pyo3(signature = (access_key_id, secret_access_key, session_token=None, ttl_seconds=900, now_ts=None))]
    pub fn sign_iam_token(
        &self,
        py: Python<'_>,
        access_key_id: &str,
        secret_access_key: &str,
        session_token: Option<&str>,
        ttl_seconds: i64,
        now_ts: Option<f64>,
    ) -> PyResult<String> {
        let ttl = validate_ttl_seconds(ttl_seconds, "AWS RDS")?;
        let dialer = self.inner.clone();
        let ak = access_key_id.to_owned();
        let sk = secret_access_key.to_owned();
        let st = session_token.map(str::to_owned);
        py.detach(move || dialer.sign_iam_token(&ak, &sk, st.as_deref(), ttl, now_ts))
            .map_err(PyValueError::new_err)
    }
}

/// Native AWS Aurora DSQL IAM (`dsql` `DbConnect` / `DbConnectAdmin`) and TLS dialer.
#[pyclass(name = "AwsAuroraDsqlDialer", frozen, immutable_type, from_py_object)]
#[derive(Clone, Debug)]
pub struct AwsAuroraDsqlDialer {
    inner: RsAwsAuroraDsqlDialer,
}

#[pymethods]
impl AwsAuroraDsqlDialer {
    #[new]
    #[pyo3(signature = (endpoint_host, port=None, region=None, admin=false))]
    pub fn new(
        endpoint_host: &str,
        port: Option<i64>,
        region: Option<&str>,
        admin: bool,
    ) -> PyResult<Self> {
        let parsed_port = validate_optional_port(port, "AWS Aurora DSQL")?;
        let inner = RsAwsAuroraDsqlDialer::new(endpoint_host, parsed_port, region, admin)
            .map_err(PyValueError::new_err)?;
        Ok(Self { inner })
    }

    #[getter]
    pub fn endpoint_host(&self) -> String {
        self.inner.endpoint_host.clone()
    }

    #[getter]
    pub fn hostname(&self) -> String {
        self.inner.endpoint_host.clone()
    }

    #[getter]
    pub fn port(&self) -> u16 {
        self.inner.server_port
    }

    #[getter]
    pub fn server_port(&self) -> u16 {
        self.inner.server_port
    }

    #[getter]
    pub fn region(&self) -> String {
        self.inner.region.clone()
    }

    #[getter]
    pub fn cluster_id(&self) -> Option<String> {
        self.inner.cluster_id.clone()
    }

    #[getter]
    pub fn admin(&self) -> bool {
        self.inner.admin
    }

    #[getter]
    pub fn action(&self) -> &'static str {
        self.inner.action()
    }

    #[pyo3(signature = (access_key_id, secret_access_key, session_token=None, ttl_seconds=900, now_ts=None))]
    pub fn sign_iam_token(
        &self,
        py: Python<'_>,
        access_key_id: &str,
        secret_access_key: &str,
        session_token: Option<&str>,
        ttl_seconds: i64,
        now_ts: Option<f64>,
    ) -> PyResult<String> {
        let ttl = validate_ttl_seconds(ttl_seconds, "AWS Aurora DSQL")?;
        let dialer = self.inner.clone();
        let ak = access_key_id.to_owned();
        let sk = secret_access_key.to_owned();
        let st = session_token.map(str::to_owned);
        py.detach(move || dialer.sign_iam_token(&ak, &sk, st.as_deref(), ttl, now_ts))
            .map_err(PyValueError::new_err)
    }
}

/// Native Microsoft Entra ID database endpoint parser and OAuth2 scope resolver.
#[pyclass(name = "AzureEntraDialer", frozen, immutable_type, from_py_object)]
#[derive(Clone, Debug)]
pub struct AzureEntraDialer {
    inner: RsAzureEntraDialer,
}

#[pymethods]
impl AzureEntraDialer {
    #[new]
    #[pyo3(signature = (endpoint_host, port=None, engine=None))]
    pub fn new(endpoint_host: &str, port: Option<i64>, engine: Option<&str>) -> PyResult<Self> {
        let parsed_port = validate_optional_port(port, "Azure Entra")?;
        let inner = RsAzureEntraDialer::new(endpoint_host, parsed_port, engine)
            .map_err(PyValueError::new_err)?;
        Ok(Self { inner })
    }

    #[getter]
    pub fn endpoint_host(&self) -> String {
        self.inner.endpoint_host.clone()
    }

    #[getter]
    pub fn port(&self) -> u16 {
        self.inner.server_port
    }

    #[getter]
    pub fn server_port(&self) -> u16 {
        self.inner.server_port
    }

    #[getter]
    pub fn engine(&self) -> &'static str {
        self.inner.engine.as_str()
    }

    #[getter]
    pub fn scope(&self) -> &'static str {
        self.inner.scope()
    }

    #[getter]
    pub fn cloud(&self) -> &'static str {
        self.inner.cloud.as_str()
    }

    #[getter]
    pub fn authority_host(&self) -> &'static str {
        self.inner.authority_host()
    }

    #[getter]
    pub fn server_name(&self) -> Option<String> {
        self.inner.server_name.clone()
    }
}

/// Return the bundled official AWS RDS Global Root CA PEM certificates.
#[pyfunction]
pub fn aws_rds_root_ca_pem() -> &'static str {
    rs_aws_rds_root_ca_pem()
}
