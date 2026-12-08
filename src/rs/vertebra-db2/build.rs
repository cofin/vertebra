fn main() {
    println!("cargo:rerun-if-env-changed=PYO3_PYTHON");
    #[cfg(unix)]
    {
        pyo3_build_config::add_extension_module_link_args();
    }
}
