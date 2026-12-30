{ self }:
{
  config,
  lib,
  pkgs,
  ...
}:
let
  cfg = config.programs.nix-pacer;
  jsonFormat = pkgs.formats.json { };

  validModes = [
    "fetch"
    "serial"
    "parallel"
    "flaky"
    "exclusive"
  ];

  u16Positive = lib.types.ints.between 1 65535;
  u8Unsigned = lib.types.ints.between 0 255;
  weightOneToTenThousand = lib.types.ints.between 1 10000;

  parsePercent =
    s:
    if !(builtins.isString s) then
      null
    else
      let
        m = builtins.match "^((0|[1-9][0-9]*)(\\.[0-9]+)?)%$" s;
      in
      if m == null then
        null
      else
        let
          v = builtins.fromJSON (builtins.head m);
        in
        if v > 0 && v <= 100 then v else null;

  percentCoreSpecType = lib.types.addCheck lib.types.str (s: parsePercent s != null) // {
    description = "percentage string in (0%, 100%] (e.g. \"50%\" or \"87.5%\")";
  };

  coreSpecType = lib.types.either u16Positive percentCoreSpecType;

  ratioOpenZeroToOne = lib.types.addCheck lib.types.number (v: v > 0 && v <= 1) // {
    description = "number in (0, 1]";
  };

  psiOpenZeroToHundred = lib.types.addCheck lib.types.number (v: v > 0 && v <= 100) // {
    description = "number in (0, 100]";
  };

  sameUnitGt =
    a: b:
    if a == null || b == null then
      false
    else if builtins.isInt a && builtins.isInt b then
      a > b
    else if builtins.isString a && builtins.isString b then
      (parsePercent a) > (parsePercent b)
    else
      false;

  filterNulls = lib.filterAttrs (_: v: v != null);

  ruleType = lib.types.submodule {
    options = {
      match = {
        pname = lib.mkOption {
          type = lib.types.nullOr lib.types.nonEmptyStr;
          default = null;
          description = "Exact derivation pname match.";
        };
        regex = lib.mkOption {
          type = lib.types.nullOr lib.types.nonEmptyStr;
          default = null;
          description = "Regular expression matched against derivation pname/name.";
        };
        pkgKey = lib.mkOption {
          type = lib.types.nullOr lib.types.nonEmptyStr;
          default = null;
          description = "Exact normalized package key match (e.g. \"python3-torch+cuda\").";
        };
      };
      mode = lib.mkOption {
        type = lib.types.nullOr (lib.types.enum validModes);
        default = null;
        description = "Optional behavioral scheduling mode override.";
      };
      quietHost = lib.mkOption {
        type = lib.types.nullOr lib.types.bool;
        default = null;
        description = "Whether an exclusive build waits for quietGate (true requires mode = \"exclusive\").";
      };
      minCores = lib.mkOption {
        type = lib.types.nullOr coreSpecType;
        default = null;
        description = "Minimum core floor (positive integer or percentage string like \"25%\").";
      };
      maxCores = lib.mkOption {
        type = lib.types.nullOr coreSpecType;
        default = null;
        description = "Maximum core ceiling (positive integer or percentage string like \"50%\").";
      };
      maxRetries = lib.mkOption {
        type = lib.types.nullOr u8Unsigned;
        default = null;
        description = "Optional explicit retry cap override for matching derivations.";
      };
    };
  };

  renderRule =
    rule:
    filterNulls {
      match = filterNulls {
        inherit (rule.match) pname regex pkgKey;
      };
      inherit (rule)
        mode
        quietHost
        minCores
        maxCores
        maxRetries
        ;
    };

  policyData = {
    inherit (cfg) autoApplyProfiles seedProfiles;
    budgets = filterNulls {
      inherit (cfg.budgets)
        cores
        soloCores
        yellowCoreBudget
        maxConcurrentJobs
        ;
    };
    quietGate = filterNulls {
      inherit (cfg.quietGate)
        maxCpuBusyRatio
        maxCpuPsiSome10
        maxLoadAvg1m
        maxWaitSeconds
        ;
    };
    retry = {
      inherit (cfg.retry) defaultMaxRetries;
    };
    rules = map renderRule cfg.rules;
  };

  ruleSelectorCount =
    r:
    (if r.match.pname != null then 1 else 0)
    + (if r.match.regex != null then 1 else 0)
    + (if r.match.pkgKey != null then 1 else 0);

  ruleHasEffect =
    r:
    r.mode != null
    || r.quietHost != null
    || r.minCores != null
    || r.maxCores != null
    || r.maxRetries != null;

  invalidMatchRules = lib.filter (r: ruleSelectorCount r != 1) cfg.rules;
  emptyEffectRules = lib.filter (r: !(ruleHasEffect r)) cfg.rules;
  invalidQuietHostRules = lib.filter (r: r.quietHost == true && r.mode != "exclusive") cfg.rules;
  invalidCoreBoundRules = lib.filter (r: sameUnitGt r.minCores r.maxCores) cfg.rules;
in
{
  options.programs.nix-pacer = {
    enable = lib.mkEnableOption "nix-pacer adaptive local NixOS build orchestrator";

    package = lib.mkOption {
      type = lib.types.package;
      default = self.packages.${pkgs.stdenv.hostPlatform.system}.nix-pacer;
      defaultText = lib.literalExpression "inputs.nix-pacer.packages.\${pkgs.stdenv.hostPlatform.system}.nix-pacer";
      description = "The nix-pacer package to install.";
    };

    autoApplyProfiles = lib.mkOption {
      type = lib.types.bool;
      default = true;
      description = "Automatically apply high-confidence empirical profiles to unpinned derivations.";
    };

    budgets = {
      cores = lib.mkOption {
        type = lib.types.nullOr coreSpecType;
        default = null;
        description = "Concurrent green core budget (positive integer or \"<pct>%\"; null auto-sizes from host CPUs).";
      };
      soloCores = lib.mkOption {
        type = lib.types.nullOr coreSpecType;
        default = null;
        description = "Solo and exclusive core budget (positive integer or \"<pct>%\"; null uses 100% or explicit cores).";
      };
      yellowCoreBudget = lib.mkOption {
        type = lib.types.nullOr coreSpecType;
        default = null;
        description = "Reduced core budget under yellow pressure (positive integer or \"<pct>%\"; null auto-scales).";
      };
      maxConcurrentJobs = lib.mkOption {
        type = lib.types.nullOr u16Positive;
        default = null;
        description = "Maximum concurrent nix build jobs under green pressure (null auto-scales from host hardware and build users).";
      };
    };

    quietGate = {
      maxCpuBusyRatio = lib.mkOption {
        type = lib.types.nullOr ratioOpenZeroToOne;
        default = null;
        description = "Maximum 5s rolling /proc/stat CPU busy ratio before starting a quietHost exclusive build (null defaults to 0.15; mutually exclusive with maxLoadAvg1m).";
      };
      maxCpuPsiSome10 = lib.mkOption {
        type = lib.types.nullOr psiOpenZeroToHundred;
        default = null;
        description = "Maximum /proc/pressure/cpu some.avg10 before starting a quietHost exclusive build (null defaults to 5.0).";
      };
      maxLoadAvg1m = lib.mkOption {
        type = lib.types.nullOr lib.types.numbers.positive;
        default = null;
        description = "Optional absolute 1-minute loadavg override for quietGate (mutually exclusive with maxCpuBusyRatio).";
      };
      maxWaitSeconds = lib.mkOption {
        type = lib.types.ints.unsigned;
        default = 180;
        description = "Maximum seconds to wait for quietGate to settle after active builds drain.";
      };
    };

    retry = {
      defaultMaxRetries = lib.mkOption {
        type = u8Unsigned;
        default = 2;
        description = "Default maximum retry attempts for retryable failure classes.";
      };
    };

    rules = lib.mkOption {
      type = lib.types.listOf ruleType;
      default = [ ];
      description = "Ordered manual scheduling and resource override rules rendered to /etc/nix-pacer/policy.json.";
    };

    daemonPriority = {
      enable = lib.mkEnableOption "low-priority nix-daemon slice and CPU/I/O scheduling preset for interactive workstations";

      cpuWeight = lib.mkOption {
        type = weightOneToTenThousand;
        default = 20;
        description = "Systemd CPUWeight on nix.slice (sibling of user.slice) when daemonPriority is enabled.";
      };

      ioWeight = lib.mkOption {
        type = weightOneToTenThousand;
        default = 20;
        description = "Systemd IOWeight on nix.slice when daemonPriority is enabled.";
      };

      cpuSchedPolicy = lib.mkOption {
        type = lib.types.enum [
          "other"
          "batch"
          "idle"
        ];
        default = "batch";
        description = "CPU scheduling policy for nix-daemon (nix.daemonCPUSchedPolicy) when daemonPriority is enabled.";
      };

      ioSchedClass = lib.mkOption {
        type = lib.types.enum [
          "none"
          "rt"
          "best-effort"
          "idle"
        ];
        default = "idle";
        description = "I/O scheduling class for nix-daemon (nix.daemonIOSchedClass) when daemonPriority is enabled.";
      };
    };

    seedProfiles = lib.mkOption {
      type = lib.types.listOf lib.types.path;
      default = [ ];
      description = "Declarative profile bundle paths emitted into policy.json seedProfiles for idempotent startup import.";
    };
  };

  config = lib.mkIf cfg.enable (
    lib.mkMerge [
      {
        assertions = [
          {
            assertion = invalidMatchRules == [ ];
            message = "Every entry in programs.nix-pacer.rules must specify exactly one of match.pname, match.regex, or match.pkgKey.";
          }
          {
            assertion = emptyEffectRules == [ ];
            message = "Every entry in programs.nix-pacer.rules must set at least one of mode, quietHost, minCores, maxCores, or maxRetries.";
          }
          {
            assertion = invalidQuietHostRules == [ ];
            message = "programs.nix-pacer.rules entries with quietHost = true must also set mode = \"exclusive\".";
          }
          {
            assertion = !(cfg.quietGate.maxCpuBusyRatio != null && cfg.quietGate.maxLoadAvg1m != null);
            message = "programs.nix-pacer.quietGate.maxCpuBusyRatio and maxLoadAvg1m are mutually exclusive.";
          }
          {
            assertion = invalidCoreBoundRules == [ ];
            message = "programs.nix-pacer.rules has minCores > maxCores for same-unit bounds.";
          }
          {
            assertion = !(sameUnitGt cfg.budgets.yellowCoreBudget cfg.budgets.cores);
            message = "programs.nix-pacer.budgets.yellowCoreBudget cannot exceed programs.nix-pacer.budgets.cores.";
          }
        ];

        environment.systemPackages = [ cfg.package ];
        environment.etc."nix-pacer/policy.json".source =
          jsonFormat.generate "nix-pacer-policy.json" policyData;
      }
      (lib.mkIf cfg.daemonPriority.enable {
        systemd.slices.nix.sliceConfig = {
          CPUWeight = lib.mkDefault cfg.daemonPriority.cpuWeight;
          IOWeight = lib.mkDefault cfg.daemonPriority.ioWeight;
        };
        systemd.services.nix-daemon.serviceConfig.Slice = lib.mkDefault "nix-build.slice";
        nix.daemonCPUSchedPolicy = lib.mkDefault cfg.daemonPriority.cpuSchedPolicy;
        nix.daemonIOSchedClass = lib.mkDefault cfg.daemonPriority.ioSchedClass;
      })
    ]
  );
}
