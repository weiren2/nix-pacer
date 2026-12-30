{
  lib,
  rustPlatform,
  pkg-config,
  installShellFiles,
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

  nativeBuildInputs = [
    pkg-config
    installShellFiles
  ];
  buildInputs = [ sqlite ];

  preBuild = ''
    export NIX_PACER_GEN_DIR="$TMPDIR/nix-pacer-gen"
  '';

  postInstall = ''
    installShellCompletion --cmd nix-pacer \
      --bash "$NIX_PACER_GEN_DIR/completions/nix-pacer.bash" \
      --zsh "$NIX_PACER_GEN_DIR/completions/_nix-pacer" \
      --fish "$NIX_PACER_GEN_DIR/completions/nix-pacer.fish"
    installManPage "$NIX_PACER_GEN_DIR/man/"*.1
  '';

  meta = {
    description = "Adaptive, profiling local NixOS build orchestrator";
    homepage = "https://github.com/weiren2/nix-pacer";
    mainProgram = "nix-pacer";
    platforms = lib.platforms.unix;
    license = lib.licenses.mit;
  };
}
