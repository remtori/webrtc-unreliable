fn main() {
  napi_build::setup();
  println!("cargo:rustc-env=OPENSSL_STATIC=1");
}
