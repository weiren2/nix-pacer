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
  pname = "pacer";
  version = if gitRev == "unknown" then baseVersion else "${baseVersion}+${gitRev}";

  src = lib.fileset.toSource {
    root = ./..;
    fileset = lib.fileset.unions [
      ../Cargo.toml
      ../Cargo.lock
      ../LICENSE
      ../build.rs
      ../migrations
      ../src
      (lib.fileset.maybeMissing ../tests)
    ];
  };

  cargoLock.lockFile = ../Cargo.lock;

  PACER_GIT_REV = gitRev;
  PACER_BUILD_SOURCE = "nix";

  nativeBuildInputs = [ pkg-config ];
  buildInputs = [ sqlite ];

  meta = {
    description = "Adaptive, profiling local NixOS build orchestrator";
    homepage = "https://github.com/weiren2/nix-pacer";
    mainProgram = "pacer";
    platforms = lib.platforms.unix;
    license = lib.licenses.mit;
  };
}
