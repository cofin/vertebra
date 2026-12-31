fn main() {
    println!("cargo:rerun-if-env-changed=PYO3_PYTHON");
    pyo3_build_config::use_pyo3_cfgs();
    #[cfg(unix)]
    {
        pyo3_build_config::add_extension_module_link_args();
    }
}
