fn main() {
  prost_build::compile_protos(&["proto/prequal_lb_config.proto"], &["proto/"]).unwrap();
}
