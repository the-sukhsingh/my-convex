fn main() {
    println!("cargo:rerun-if-changed=build.rs");
    let target = std::env::var("TARGET").expect("Cargo supplies TARGET");
    if target.ends_with("-windows-msvc") {
        let variables = [
            "CXXFLAGS".to_owned(),
            "HOST_CXXFLAGS".to_owned(),
            "TARGET_CXXFLAGS".to_owned(),
            format!("CXXFLAGS_{}", target.replace('-', "_")),
            format!("CXXFLAGS_{target}"),
        ];
        let mut exceptions = false;
        for name in variables {
            println!("cargo:rerun-if-env-changed={name}");
            if let Ok(flags) = std::env::var(name) {
                exceptions |= flags
                    .split_ascii_whitespace()
                    .any(|flag| matches!(flag, "/EHsc" | "-EHsc"));
            }
        }
        assert!(
            exceptions,
            "Bundled DuckDB requires /EHsc for MSVC C++ exception cleanup. Build from the workspace root to load .cargo/config.toml; custom CXXFLAGS must retain /EHsc."
        );
    }
    // Bundled DuckDB's Windows file-lock diagnostics use Restart Manager.
    // Keep this out of non-Windows builds and link it for every crate target.
    if std::env::var("CARGO_CFG_TARGET_OS").as_deref() == Ok("windows") {
        println!("cargo:rustc-link-lib=rstrtmgr");
    }
}
