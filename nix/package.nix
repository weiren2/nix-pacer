{
  lib,
  rustPlatform,
  pkg-config,
  sqlite,
  gitRev ? "unknown",
}:
let
  baseVersion = (lib.importTOML ../Cargo.toml).package.version;
in
rustPlatform.buildRustPackage {
  pname = "nix-pacer";
  version = if gitRev == "unknown" then baseVersion else "${baseVersion}+${gitRev}";

  src = lib.fileset.toSource {
    root = ./..;
    fileset = lib.fileset.unions [
      ../Cargo.toml
      ../Cargo.lock
      ../LICENSE
      ../build.rs
      ../src
      (lib.fileset.maybeMissing ../tests)
    ];
  };

  cargoLock.lockFile = ../Cargo.lock;

  NIX_PACER_GIT_REV = gitRev;
  NIX_PACER_BUILD_SOURCE = "nix";

  nativeBuildInputs = [ pkg-config ];
  buildInputs = [ sqlite ];

  meta = {
    description = "Adaptive, profiling local NixOS build orchestrator";
    homepage = "https://github.com/weiren2/nix-pacer";
    mainProgram = "nix-pacer";
    platforms = lib.platforms.unix;
    license = lib.licenses.mit;
  };
}
