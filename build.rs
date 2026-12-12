fn main() {
    println!("cargo:rerun-if-changed=build.rs");
    // Bundled DuckDB's Windows file-lock diagnostics use Restart Manager.
    // Keep this out of non-Windows builds and link it for every crate target.
    if std::env::var("CARGO_CFG_TARGET_OS").as_deref() == Ok("windows") {
        println!("cargo:rustc-link-lib=rstrtmgr");
    }
}
