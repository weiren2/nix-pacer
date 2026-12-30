{ self, pkgs }:
let
  inherit (pkgs) lib;
  nixPacerModule = import ./module.nix { inherit self; };
  nixPacerPkg = self.packages.${pkgs.stdenv.hostPlatform.system}.nix-pacer;

  sampleSeedBundle = pkgs.writeText "seed-bundle.json" (
    builtins.toJSON {
      schemaVersion = "nix-pacer-profile-bundle/v1";
      profiles = [ ];
    }
  );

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
      systemd = {
        slices = lib.mkOption {
          type = lib.types.attrsOf (
            lib.types.submodule {
              options.sliceConfig = lib.mkOption {
                type = lib.types.attrsOf (
                  lib.types.oneOf [
                    lib.types.int
                    lib.types.str
                    lib.types.bool
                  ]
                );
                default = { };
              };
            }
          );
          default = { };
        };
        services = lib.mkOption {
          type = lib.types.attrsOf (
            lib.types.submodule {
              options.serviceConfig = lib.mkOption {
                type = lib.types.attrsOf (
                  lib.types.oneOf [
                    lib.types.int
                    lib.types.str
                    lib.types.bool
                  ]
                );
                default = { };
              };
            }
          );
          default = { };
        };
      };
      nix = {
        daemonCPUSchedPolicy = lib.mkOption {
          type = lib.types.nullOr (
            lib.types.enum [
              "other"
              "batch"
              "idle"
            ]
          );
          default = null;
        };
        daemonIOSchedClass = lib.mkOption {
          type = lib.types.nullOr (
            lib.types.enum [
              "none"
              "rt"
              "best-effort"
              "idle"
            ]
          );
          default = null;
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

  disabledWithDaemonPriorityEval = evalNixPacer {
    programs.nix-pacer = {
      enable = false;
      daemonPriority.enable = true;
    };
  };

  defaultEnabledEval = evalNixPacer {
    programs.nix-pacer = {
      enable = true;
      package = pkgs.emptyFile;
    };
  };

  daemonPriorityEval = evalNixPacer {
    programs.nix-pacer = {
      enable = true;
      package = pkgs.emptyFile;
      daemonPriority.enable = true;
    };
  };

  daemonPriorityCustomEval = evalNixPacer {
    programs.nix-pacer = {
      enable = true;
      package = pkgs.emptyFile;
      daemonPriority = {
        enable = true;
        cpuWeight = 40;
        ioWeight = 50;
        cpuSchedPolicy = "idle";
        ioSchedClass = "best-effort";
      };
    };
  };

  daemonPriorityOverrideEval = evalNixPacer {
    programs.nix-pacer = {
      enable = true;
      package = pkgs.emptyFile;
      daemonPriority.enable = true;
    };
    systemd.slices.nix.sliceConfig.CPUWeight = 55;
    systemd.services.nix-daemon.serviceConfig.Slice = "custom-nix.slice";
    nix.daemonCPUSchedPolicy = "other";
    nix.daemonIOSchedClass = "best-effort";
  };

  customEval = evalNixPacer {
    programs.nix-pacer = {
      enable = true;
      package = pkgs.emptyFile;
      autoApplyProfiles = false;
      seedProfiles = [ sampleSeedBundle ];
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

  badDaemonWeightZeroEval = evalNixPacer {
    programs.nix-pacer = {
      enable = true;
      package = pkgs.emptyFile;
      daemonPriority = {
        enable = true;
        cpuWeight = 0;
      };
    };
  };

  badDaemonWeightHighEval = evalNixPacer {
    programs.nix-pacer = {
      enable = true;
      package = pkgs.emptyFile;
      daemonPriority = {
        enable = true;
        ioWeight = 10001;
      };
    };
  };

  failedAssertions = eval: lib.filter (a: !a.assertion) eval.config.assertions;
  typeCheckFails = eval: !(builtins.tryEval eval.config.programs.nix-pacer.budgets.cores).success;
  daemonWeightFails =
    field: eval: !(builtins.tryEval eval.config.programs.nix-pacer.daemonPriority.${field}).success;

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
      name = "disabled-no-daemon-priority";
      ok =
        !(disabledWithDaemonPriorityEval.config.systemd.slices ? nix)
        && !(disabledWithDaemonPriorityEval.config.systemd.services ? nix-daemon)
        && disabledWithDaemonPriorityEval.config.nix.daemonCPUSchedPolicy == null
        && disabledWithDaemonPriorityEval.config.nix.daemonIOSchedClass == null;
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
      name = "default-enabled-leaves-daemon-priority-unset";
      ok =
        defaultEnabledEval.config.programs.nix-pacer.daemonPriority.enable == false
        && !(defaultEnabledEval.config.systemd.slices ? nix)
        && !(defaultEnabledEval.config.systemd.services ? nix-daemon)
        && defaultEnabledEval.config.nix.daemonCPUSchedPolicy == null
        && defaultEnabledEval.config.nix.daemonIOSchedClass == null;
    }
    {
      name = "daemon-priority-defaults";
      ok =
        failedAssertions daemonPriorityEval == [ ]
        &&
          daemonPriorityEval.config.systemd.slices.nix.sliceConfig == {
            CPUWeight = 20;
            IOWeight = 20;
          }
        && daemonPriorityEval.config.systemd.services.nix-daemon.serviceConfig.Slice == "nix-build.slice"
        && daemonPriorityEval.config.nix.daemonCPUSchedPolicy == "batch"
        && daemonPriorityEval.config.nix.daemonIOSchedClass == "idle";
    }
    {
      name = "daemon-priority-custom-knobs";
      ok =
        failedAssertions daemonPriorityCustomEval == [ ]
        &&
          daemonPriorityCustomEval.config.systemd.slices.nix.sliceConfig == {
            CPUWeight = 40;
            IOWeight = 50;
          }
        &&
          daemonPriorityCustomEval.config.systemd.services.nix-daemon.serviceConfig.Slice == "nix-build.slice"
        && daemonPriorityCustomEval.config.nix.daemonCPUSchedPolicy == "idle"
        && daemonPriorityCustomEval.config.nix.daemonIOSchedClass == "best-effort";
    }
    {
      name = "daemon-priority-mkdefault-overrideable";
      ok =
        failedAssertions daemonPriorityOverrideEval == [ ]
        &&
          daemonPriorityOverrideEval.config.systemd.slices.nix.sliceConfig == {
            CPUWeight = 55;
            IOWeight = 20;
          }
        &&
          daemonPriorityOverrideEval.config.systemd.services.nix-daemon.serviceConfig.Slice
          == "custom-nix.slice"
        && daemonPriorityOverrideEval.config.nix.daemonCPUSchedPolicy == "other"
        && daemonPriorityOverrideEval.config.nix.daemonIOSchedClass == "best-effort";
    }
    {
      name = "rejects-zero-daemon-cpu-weight";
      ok = daemonWeightFails "cpuWeight" badDaemonWeightZeroEval;
    }
    {
      name = "rejects-over-10000-daemon-io-weight";
      ok = daemonWeightFails "ioWeight" badDaemonWeightHighEval;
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
        .seedProfiles == [] and
        .budgets == {} and
        .quietGate == { maxWaitSeconds: 180 } and
        .retry == { defaultMaxRetries: 2 } and
        .rules == [] and
        (has("classes") | not)
      ' ${defaultPolicyFile} > /dev/null

      jq -e --arg seed "${sampleSeedBundle}" '
        .autoApplyProfiles == false and
        .seedProfiles == [$seed] and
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

  packaging = pkgs.runCommand "nix-pacer-packaging-check" { } ''
    test -s ${nixPacerPkg}/bin/nix-pacer
    test -s ${nixPacerPkg}/share/bash-completion/completions/nix-pacer.bash
    test -s ${nixPacerPkg}/share/zsh/site-functions/_nix-pacer
    test -s ${nixPacerPkg}/share/fish/vendor_completions.d/nix-pacer.fish
    test -s ${nixPacerPkg}/share/man/man1/nix-pacer.1.gz || test -s ${nixPacerPkg}/share/man/man1/nix-pacer.1
    test -s ${nixPacerPkg}/share/man/man1/nix-pacer-plan.1.gz || test -s ${nixPacerPkg}/share/man/man1/nix-pacer-plan.1
    test -s ${nixPacerPkg}/share/man/man1/nix-pacer-watch.1.gz || test -s ${nixPacerPkg}/share/man/man1/nix-pacer-watch.1
    test -s ${nixPacerPkg}/share/man/man1/nix-pacer-profile-seed.1.gz || test -s ${nixPacerPkg}/share/man/man1/nix-pacer-profile-seed.1
    touch "$out"
  '';
}
