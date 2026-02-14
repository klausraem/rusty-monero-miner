use std::env;

fn main() {
    let mut config = cmake::Config::new("randomx");
    config.profile("Release");
    config.define("ARCH", "native"); // Otimiza para o Xeon v4
    config.define("WITH_JIT", "ON"); // LIGA O TURBO DO CÓDIGO
    
    let dst = config.build();

    println!("cargo:rustc-link-search=native={}/lib", dst.display());
    println!("cargo:rustc-link-lib=static=randomx");
    println!("cargo:rustc-link-lib=stdc++");
    println!("cargo:rerun-if-changed=randomx");
}