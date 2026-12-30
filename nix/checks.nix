{ self, pkgs }:
let
  inherit (pkgs) lib;
  nixPacerModule = import ./module.nix { inherit self; };
  nixPacerPkg = self.packages.${pkgs.stdenv.hostPlatform.system}.nix-pacer;

  stubBaseModule = {
    options = {
      environment = {
        systemPackages = lib.mkOption {
          type = lib.types.listOf lib.types.package;
          default = [ ];
        };
        etc = lib.mkOption {
          type = lib.types.attrsOf (
            lib.types.submodule {
              options.source = lib.mkOption {
                type = lib.types.path;
              };
            }
          );
          default = { };
        };
      };
      assertions = lib.mkOption {
        type = lib.types.listOf (
          lib.types.submodule {
            options = {
              assertion = lib.mkOption { type = lib.types.bool; };
              message = lib.mkOption { type = lib.types.str; };
            };
          }
        );
        default = [ ];
      };
    };
    config._module.args.pkgs = pkgs;
  };

  evalNixPacer =
    moduleConfig:
    lib.evalModules {
      modules = [
        stubBaseModule
        nixPacerModule
        moduleConfig
      ];
    };

  disabledEval = evalNixPacer { };

  defaultEnabledEval = evalNixPacer {
    programs.nix-pacer = {
      enable = true;
      package = pkgs.emptyFile;
    };
  };

  customEval = evalNixPacer {
    programs.nix-pacer = {
      enable = true;
      package = pkgs.emptyFile;
      autoApplyProfiles = false;
      budgets = {
        cores = "85%";
        soloCores = "100%";
        yellowCoreBudget = "50%";
        maxConcurrentJobs = 8;
      };
      quietGate = {
        maxCpuBusyRatio = 0.2;
        maxCpuPsiSome10 = 6.5;
        maxWaitSeconds = 120;
      };
      retry.defaultMaxRetries = 3;
      rules = [
        {
          match.pkgKey = "firefox-unwrapped";
          mode = "exclusive";
          quietHost = true;
        }
        {
          match.pkgKey = "python3-torch+cuda";
          maxCores = "50%";
        }
        {
          match.pname = "chromium";
          mode = "exclusive";
          quietHost = false;
          minCores = 4;
          maxCores = 24;
          maxRetries = 1;
        }
        {
          match.regex = "^(librewolf|thunderbird)-unwrapped$";
          mode = "exclusive";
        }
      ];
    };
  };

  badEmptyMatchEval = evalNixPacer {
    programs.nix-pacer = {
      enable = true;
      package = pkgs.emptyFile;
      rules = [ { mode = "exclusive"; } ];
    };
  };

  badMultiMatchEval = evalNixPacer {
    programs.nix-pacer = {
      enable = true;
      package = pkgs.emptyFile;
      rules = [
        {
          match = {
            pname = "chromium";
            pkgKey = "chromium";
          };
          mode = "exclusive";
        }
      ];
    };
  };

  badEmptyEffectEval = evalNixPacer {
    programs.nix-pacer = {
      enable = true;
      package = pkgs.emptyFile;
      rules = [ { match.pkgKey = "chromium"; } ];
    };
  };

  badQuietHostNonExclusiveEval = evalNixPacer {
    programs.nix-pacer = {
      enable = true;
      package = pkgs.emptyFile;
      rules = [
        {
          match.pkgKey = "chromium";
          mode = "parallel";
          quietHost = true;
        }
      ];
    };
  };

  badQuietHostNoModeEval = evalNixPacer {
    programs.nix-pacer = {
      enable = true;
      package = pkgs.emptyFile;
      rules = [
        {
          match.pkgKey = "chromium";
          quietHost = true;
        }
      ];
    };
  };

  badQuietGateXorEval = evalNixPacer {
    programs.nix-pacer = {
      enable = true;
      package = pkgs.emptyFile;
      quietGate = {
        maxCpuBusyRatio = 0.15;
        maxLoadAvg1m = 4.0;
      };
    };
  };

  badRuleIntBoundsEval = evalNixPacer {
    programs.nix-pacer = {
      enable = true;
      package = pkgs.emptyFile;
      rules = [
        {
          match.pkgKey = "llvm";
          minCores = 16;
          maxCores = 8;
        }
      ];
    };
  };

  badRulePctBoundsEval = evalNixPacer {
    programs.nix-pacer = {
      enable = true;
      package = pkgs.emptyFile;
      rules = [
        {
          match.pkgKey = "llvm";
          minCores = "75%";
          maxCores = "50%";
        }
      ];
    };
  };

  badBudgetBoundsEval = evalNixPacer {
    programs.nix-pacer = {
      enable = true;
      package = pkgs.emptyFile;
      budgets = {
        cores = "50%";
        yellowCoreBudget = "75%";
      };
    };
  };

  badZeroPercentEval = evalNixPacer {
    programs.nix-pacer = {
      enable = true;
      package = pkgs.emptyFile;
      budgets.cores = "0%";
    };
  };

  badOverHundredPercentEval = evalNixPacer {
    programs.nix-pacer = {
      enable = true;
      package = pkgs.emptyFile;
      budgets.cores = "100.1%";
    };
  };

  badZeroIntCoresEval = evalNixPacer {
    programs.nix-pacer = {
      enable = true;
      package = pkgs.emptyFile;
      budgets.cores = 0;
    };
  };

  failedAssertions = eval: lib.filter (a: !a.assertion) eval.config.assertions;
  typeCheckFails = eval: !(builtins.tryEval eval.config.programs.nix-pacer.budgets.cores).success;

  evalChecks = [
    {
      name = "disabled-no-packages";
      ok = disabledEval.config.environment.systemPackages == [ ];
    }
    {
      name = "disabled-no-etc";
      ok = !(disabledEval.config.environment.etc ? "nix-pacer/policy.json");
    }
    {
      name = "default-enabled-assertions";
      ok = failedAssertions defaultEnabledEval == [ ];
    }
    {
      name = "default-enabled-package";
      ok = defaultEnabledEval.config.environment.systemPackages == [ pkgs.emptyFile ];
    }
    {
      name = "custom-enabled-assertions";
      ok = failedAssertions customEval == [ ];
    }
    {
      name = "rejects-empty-rule-match";
      ok = failedAssertions badEmptyMatchEval != [ ];
    }
    {
      name = "rejects-multi-rule-match";
      ok = failedAssertions badMultiMatchEval != [ ];
    }
    {
      name = "rejects-empty-rule-effect";
      ok = failedAssertions badEmptyEffectEval != [ ];
    }
    {
      name = "rejects-quiet-host-on-non-exclusive";
      ok = failedAssertions badQuietHostNonExclusiveEval != [ ];
    }
    {
      name = "rejects-quiet-host-without-mode";
      ok = failedAssertions badQuietHostNoModeEval != [ ];
    }
    {
      name = "rejects-quiet-gate-xor";
      ok = failedAssertions badQuietGateXorEval != [ ];
    }
    {
      name = "rejects-inverted-int-rule-bounds";
      ok = failedAssertions badRuleIntBoundsEval != [ ];
    }
    {
      name = "rejects-inverted-percent-rule-bounds";
      ok = failedAssertions badRulePctBoundsEval != [ ];
    }
    {
      name = "rejects-yellow-exceeding-cores";
      ok = failedAssertions badBudgetBoundsEval != [ ];
    }
    {
      name = "rejects-zero-percent-core-spec";
      ok = typeCheckFails badZeroPercentEval;
    }
    {
      name = "rejects-over-100-percent-core-spec";
      ok = typeCheckFails badOverHundredPercentEval;
    }
    {
      name = "rejects-zero-int-core-spec";
      ok = typeCheckFails badZeroIntCoresEval;
    }
  ];

  failures = lib.filter (c: !c.ok) evalChecks;

  defaultPolicyFile = defaultEnabledEval.config.environment.etc."nix-pacer/policy.json".source;
  customPolicyFile = customEval.config.environment.etc."nix-pacer/policy.json".source;

  nixSources = lib.fileset.toSource {
    root = ./..;
    fileset = lib.fileset.fileFilter (file: file.hasExt "nix") ./..;
  };
in
{
  nix-pacer = nixPacerPkg;

  module =
    assert lib.assertMsg (failures == [ ])
      "nix-pacer NixOS module check failed: ${lib.concatStringsSep ", " (map (c: c.name) failures)}";
    pkgs.runCommand "nix-pacer-module-check" { nativeBuildInputs = [ pkgs.jq ]; } ''
      jq -e '
        .autoApplyProfiles == true and
        .budgets == {} and
        .quietGate == { maxWaitSeconds: 180 } and
        .retry == { defaultMaxRetries: 2 } and
        .rules == [] and
        (has("classes") | not)
      ' ${defaultPolicyFile} > /dev/null

      jq -e '
        .autoApplyProfiles == false and
        .budgets == { cores: "85%", soloCores: "100%", yellowCoreBudget: "50%", maxConcurrentJobs: 8 } and
        .quietGate == { maxCpuBusyRatio: 0.2, maxCpuPsiSome10: 6.5, maxWaitSeconds: 120 } and
        .retry == { defaultMaxRetries: 3 } and
        (.rules | length) == 4 and
        .rules[0] == { match: { pkgKey: "firefox-unwrapped" }, mode: "exclusive", quietHost: true } and
        .rules[1] == { match: { pkgKey: "python3-torch+cuda" }, maxCores: "50%" } and
        .rules[2] == { match: { pname: "chromium" }, mode: "exclusive", quietHost: false, minCores: 4, maxCores: 24, maxRetries: 1 } and
        .rules[3] == { match: { regex: "^(librewolf|thunderbird)-unwrapped$" }, mode: "exclusive" }
      ' ${customPolicyFile} > /dev/null

      echo "Verified ${toString (builtins.length evalChecks)} eval checks and 2 rendered policy JSON schemas." > "$out"
    '';

  policy-e2e = pkgs.runCommand "nix-pacer-policy-e2e-check" { } ''
    ${nixPacerPkg}/bin/nix-pacer profile report --policy ${defaultPolicyFile} --state-db "$TMPDIR/state.db" > /dev/null
    ${nixPacerPkg}/bin/nix-pacer profile report --policy ${customPolicyFile} --state-db "$TMPDIR/state.db" > /dev/null

    echo '{"autoApplyProfile": true}' > "$TMPDIR/bad.json"
    if ${nixPacerPkg}/bin/nix-pacer profile report --policy "$TMPDIR/bad.json" --state-db "$TMPDIR/state.db" 2>/dev/null; then
      echo "expected nix-pacer to reject unknown policy JSON field" >&2
      exit 1
    fi

    touch "$out"
  '';

  fmt = pkgs.runCommand "nix-pacer-nixfmt-check" { nativeBuildInputs = [ pkgs.nixfmt ]; } ''
    find ${nixSources} -name '*.nix' -exec nixfmt --check {} +
    touch "$out"
  '';
}
