fn main() {
    println!("cargo:rerun-if-env-changed=PYO3_PYTHON");
    println!("cargo::rustc-check-cfg=cfg(Py_GIL_DISABLED)");
    if std::env::var_os("CARGO_FEATURE_PYO3").is_some() {
        pyo3_build_config::use_pyo3_cfgs();
        if std::env::var_os("CARGO_CFG_UNIX").is_some()
            && let Some(lib_dir) = pyo3_build_config::get().lib_dir()
        {
            println!("cargo:rustc-link-arg=-Wl,-rpath,{lib_dir}");
        }
    }
}
