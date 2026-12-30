{
  description = "Adaptive, profiling local NixOS build orchestrator";

  inputs = {
    nixpkgs.url = "github:nixos/nixpkgs/nixos-unstable";
  };

  outputs =
    { self, nixpkgs }:
    let
      systems = [
        "x86_64-linux"
        "aarch64-linux"
        "aarch64-darwin"
      ];
      forAllSystems = f: nixpkgs.lib.genAttrs systems (system: f nixpkgs.legacyPackages.${system});
      gitRev = self.shortRev or self.dirtyShortRev or "dirty";
    in
    {
      packages = forAllSystems (
        pkgs:
        let
          nix-pacer = pkgs.callPackage ./nix/package.nix { inherit gitRev; };
        in
        {
          default = nix-pacer;
          inherit nix-pacer;
        }
      );

      nixosModules = {
        default = import ./nix/module.nix { inherit self; };
        nix-pacer = self.nixosModules.default;
      };

      devShells = forAllSystems (pkgs: {
        default = pkgs.mkShell {
          packages = with pkgs; [
            rustc
            cargo
            clippy
            rustfmt
            pkg-config
            sqlite
            nixfmt
          ];
        };
      });

      formatter = forAllSystems (pkgs: pkgs.nixfmt);

      checks = forAllSystems (pkgs: import ./nix/checks.nix { inherit self pkgs; });
    };
}
