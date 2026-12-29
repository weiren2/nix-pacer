#!/bin/sh
# Deterministic fake `nix` / `nix-store` binary for offline subprocess integration tests.
set -eu

if [ -n "${FAKE_NIX_ARGV_LOG:-}" ]; then
    printf '%s\n' "$*" >> "$FAKE_NIX_ARGV_LOG"
fi

if [ -n "${FAKE_NIX_ARG_LINES_LOG:-}" ]; then
    for a in "$@"; do
        printf '[%s]\n' "$a" >> "$FAKE_NIX_ARG_LINES_LOG"
    done
    printf '===END===\n' >> "$FAKE_NIX_ARG_LINES_LOG"
fi

# Detect `nix-store` invocation (hardened flags + `--add-root <link> --indirect -r <target>`).
is_nix_store=0
for arg in "$@"; do
    if [ "$arg" = "--add-root" ]; then
        is_nix_store=1
        break
    fi
done

if [ "$is_nix_store" -eq 1 ]; then
    if [ -n "${FAKE_NIX_ENV_LOG:-}" ]; then
        {
            printf 'subcmd=nix-store\n'
            if [ "${NIX_USER_CONF_FILES+SET}" = "SET" ]; then
                printf 'NIX_USER_CONF_FILES_SET=1\n'
                printf 'NIX_USER_CONF_FILES=%s\n' "$NIX_USER_CONF_FILES"
            else
                printf 'NIX_USER_CONF_FILES_SET=0\n'
            fi
            if [ "${NIX_CONFIG+SET}" = "SET" ]; then
                printf 'NIX_CONFIG_SET=1\n'
                printf 'NIX_CONFIG_BEGIN\n%s\nNIX_CONFIG_END\n' "$NIX_CONFIG"
            else
                printf 'NIX_CONFIG_SET=0\n'
            fi
        } >> "$FAKE_NIX_ENV_LOG"
    fi
    link_path=""
    target=""
    saw_max_jobs_zero=0
    saw_builders_empty=0
    saw_substitute_false=0
    saw_indirect=0
    saw_realise=0

    while [ "$#" -gt 0 ]; do
        case "$1" in
            --add-root)
                link_path="${2:-}"
                shift 2
                ;;
            --max-jobs)
                if [ "${2:-}" = "0" ]; then
                    saw_max_jobs_zero=1
                fi
                shift 2
                ;;
            --option)
                if [ "${2:-}" = "builders" ] && [ "${3:-}" = "" ]; then
                    saw_builders_empty=1
                elif [ "${2:-}" = "substitute" ] && [ "${3:-}" = "false" ]; then
                    saw_substitute_false=1
                fi
                shift 3
                ;;
            --indirect)
                saw_indirect=1
                shift
                ;;
            -r|--realise)
                saw_realise=1
                shift
                ;;
            *)
                target="$1"
                shift
                ;;
        esac
    done

    if [ "$saw_max_jobs_zero" -ne 1 ] || [ "$saw_builders_empty" -ne 1 ] || [ "$saw_substitute_false" -ne 1 ] || [ "$saw_indirect" -ne 1 ] || [ "$saw_realise" -ne 1 ]; then
        printf 'error: pin_store_path missing required hardening flags\n' >&2
        exit 2
    fi
    case "$target" in
        *.drv)
            printf 'error: refusing to pin .drv path via nix-store -r: %s\n' "$target" >&2
            exit 1
            ;;
    esac
    if [ "${FAKE_NIX_GCROOT_FAIL:-0}" = "1" ]; then
        printf 'error: simulated nix-store --add-root failure\n' >&2
        exit 1
    fi
    ln -s "$target" "$link_path"
    printf '%s\n' "$target"
    exit 0
fi

while [ "$#" -gt 0 ]; do
    case "$1" in
        --extra-experimental-features|--experimental-features)
            shift 2
            ;;
        --extra-experimental-features=*|--experimental-features=*)
            shift
            ;;
        *)
            break
            ;;
    esac
done

subcmd="${1:-}"
shift || true

if [ -n "${FAKE_NIX_ENV_LOG:-}" ]; then
    {
        printf 'subcmd=%s\n' "$subcmd"
        if [ "${NIX_USER_CONF_FILES+SET}" = "SET" ]; then
            printf 'NIX_USER_CONF_FILES_SET=1\n'
            printf 'NIX_USER_CONF_FILES=%s\n' "$NIX_USER_CONF_FILES"
        else
            printf 'NIX_USER_CONF_FILES_SET=0\n'
        fi
        if [ "${NIX_CONFIG+SET}" = "SET" ]; then
            printf 'NIX_CONFIG_SET=1\n'
            printf 'NIX_CONFIG_BEGIN\n%s\nNIX_CONFIG_END\n' "$NIX_CONFIG"
        else
            printf 'NIX_CONFIG_SET=0\n'
        fi
    } >> "$FAKE_NIX_ENV_LOG"
fi

case "$subcmd" in
    store)
        action="${1:-}"
        shift || true
        case "$action" in
            info)
                if [ "${FAKE_NIX_STORE_INFO_FAIL:-0}" = "1" ]; then
                    printf 'error: nix store info unsupported\n' >&2
                    exit 1
                fi
                if [ -n "${FAKE_NIX_STORE_INFO_JSON:-}" ]; then
                    printf '%s\n' "$FAKE_NIX_STORE_INFO_JSON"
                else
                    printf '{"storeDir":"/nix/store","trusted":1,"url":"daemon","version":"2.36.0"}\n'
                fi
                exit 0
                ;;
            ping)
                if [ "${FAKE_NIX_STORE_PING_FAIL:-0}" = "1" ]; then
                    printf 'error: nix store ping failed\n' >&2
                    exit 1
                fi
                if [ -n "${FAKE_NIX_STORE_PING_JSON:-}" ]; then
                    printf '%s\n' "$FAKE_NIX_STORE_PING_JSON"
                else
                    printf '{"storeDir":"/nix/store","trusted":true,"url":"daemon","version":"2.36.0"}\n'
                fi
                exit 0
                ;;
            *)
                printf 'error: unsupported fake store action: %s\n' "$action" >&2
                exit 2
                ;;
        esac
        ;;

    config)
        if [ "${1:-}" = "show" ] && [ "${2:-}" = "--json" ]; then
            if [ -n "${FAKE_NIX_CONFIG_SHOW_SLEEP:-}" ]; then
                sleep "$FAKE_NIX_CONFIG_SHOW_SLEEP"
            fi
            if [ "${FAKE_NIX_CONFIG_SHOW_FAIL:-0}" = "1" ]; then
                printf 'error: nix config show --json failed\n' >&2
                exit 1
            fi
            if [ -n "${FAKE_NIX_CONFIG_SHOW_JSON:-}" ]; then
                printf '%s\n' "$FAKE_NIX_CONFIG_SHOW_JSON"
            else
                printf '{"use-cgroups":{"value":true},"experimental-features":{"value":["nix-command","flakes","cgroups"]},"auto-allocate-uids":{"value":false},"build-users-group":{"value":"nixbld"},"cores":{"value":0},"max-jobs":{"value":"auto"},"builders":{"value":""},"extra-builders":{"value":""}}\n'
            fi
            exit 0
        fi
        printf 'error: unsupported fake config args\n' >&2
        exit 2
        ;;

    eval)
        eval_cache_disabled=0
        while [ "$#" -gt 0 ]; do
            case "$1" in
                --raw|--impure|--show-trace|--accept-flake-config|--no-accept-flake-config|--refresh|--offline|--no-net|--recreate-lock-file|--no-write-lock-file|--no-update-lock-file|--commit-lock-file|--no-eval-cache|--eval-cache|--pure-eval|--no-pure-eval|--restrict-eval|--no-restrict-eval|--allow-import-from-derivation|--no-allow-import-from-derivation|--debugger|--ignore-try|--use-registries|--no-use-registries|--warn-dirty|--no-warn-dirty|--allow-dirty|--no-allow-dirty|--verbose|-v|--quiet|-Q|--debug)
                    shift
                    ;;
                --option)
                    if [ "${2:-}" = "eval-cache" ] && [ "${3:-}" = "false" ]; then
                        eval_cache_disabled=1
                    fi
                    shift 3
                    ;;
                --arg|--argstr|--arg-from-file|--override-input|--override-flake)
                    shift 3
                    ;;
                --update-input|--reference-lock-file|--output-lock-file|--inputs-from|--eval-store|--tarball-ttl|--arg-from-stdin|--include|-I|--store|--experimental-features|--extra-experimental-features|--substituters|--extra-substituters|--trusted-public-keys|--extra-trusted-public-keys|--netrc-file|--access-tokens|--extra-access-tokens|--flake-registry|--connect-timeout|--stalled-download-timeout|--download-attempts)
                    shift 2
                    ;;
                --*=*|-I*)
                    shift
                    ;;
                *)
                    shift
                    ;;
            esac
        done

        if [ -n "${FAKE_NIX_EVAL_SLEEP:-}" ]; then
            sleep "$FAKE_NIX_EVAL_SLEEP"
        fi
        if [ "$eval_cache_disabled" -eq 1 ] && [ -n "${FAKE_NIX_EVAL_REFRESHED_DRV:-}" ]; then
            printf '%s\n' "$FAKE_NIX_EVAL_REFRESHED_DRV"
        elif [ -n "${FAKE_NIX_EVAL_DRV:-}" ]; then
            printf '%s\n' "$FAKE_NIX_EVAL_DRV"
        else
            printf '/nix/store/00000000000000000000000000000000-toplevel.drv\n'
        fi
        exit 0
        ;;

    build)
        is_dry_run=0
        max_jobs=""
        is_print_out_paths=0
        saw_builders_empty=0
        saw_substitute_false=0
        out_link=""
        target=""
        prefetch_paths=""
        prefetch_count=0

        while [ "$#" -gt 0 ]; do
            case "$1" in
                --dry-run)
                    is_dry_run=1
                    shift
                    ;;
                --max-jobs)
                    max_jobs="${2:-}"
                    shift 2
                    ;;
                --out-link|-o)
                    out_link="${2:-}"
                    shift 2
                    ;;
                --print-out-paths)
                    is_print_out_paths=1
                    shift
                    ;;
                --log-format|--cores|--store|--experimental-features|--extra-experimental-features|--substituters|--extra-substituters|--trusted-public-keys|--extra-trusted-public-keys|--netrc-file|--access-tokens|--extra-access-tokens|--flake-registry|--connect-timeout|--stalled-download-timeout|--download-attempts|--sandbox-paths|--extra-sandbox-paths|--system|--repeat)
                    shift 2
                    ;;
                --option)
                    if [ "${2:-}" = "builders" ] && [ "${3:-}" = "" ]; then
                        saw_builders_empty=1
                    elif [ "${2:-}" = "substitute" ] && [ "${3:-}" = "false" ]; then
                        saw_substitute_false=1
                    fi
                    shift 3
                    ;;
                -L|--print-build-logs|-v|--verbose|-Q|--quiet|--debug|--no-link|--show-trace|--accept-flake-config|--no-accept-flake-config|--refresh|--offline|--no-net|--use-registries|--no-use-registries|--warn-dirty|--no-warn-dirty|--allow-dirty|--no-allow-dirty|--fallback|--no-fallback|--build-fallback|--no-build-fallback|--check|--repair|--rebuild|--substitute|--no-substitute|--use-substitutes|--builders-use-substitutes|--no-builders-use-substitutes|--keep-failed|-K|--sandbox|--no-sandbox|--relaxed-sandbox|--no-build-output)
                    shift
                    ;;
                --*=*)
                    shift
                    ;;
                *)
                    target="$1"
                    prefetch_count=$((prefetch_count + 1))
                    if [ -z "$prefetch_paths" ]; then
                        prefetch_paths="$1"
                    else
                        prefetch_paths="$prefetch_paths $1"
                    fi
                    shift
                    ;;
            esac
        done

        if [ "$is_dry_run" -eq 1 ]; then
            if [ "$max_jobs" != "1" ] || [ "$saw_builders_empty" -ne 1 ]; then
                printf 'error: dry_run_plan missing local isolation flags (max_jobs=%s, builders=%s)\n' "$max_jobs" "$saw_builders_empty" >&2
                exit 2
            fi
            if [ -n "${FAKE_NIX_GCROOT_SNAPSHOT_LOG:-}" ] && [ -n "${FAKE_NIX_GCROOT_DIR:-}" ]; then
                {
                    printf 'stage=dry_run\n'
                    if [ -d "$FAKE_NIX_GCROOT_DIR" ]; then
                        for entry in "$FAKE_NIX_GCROOT_DIR"/gcroot-*; do
                            if [ -L "$entry" ]; then
                                printf 'link=%s -> %s\n' "$(basename "$entry")" "$(readlink "$entry")"
                            fi
                        done
                    fi
                } >> "$FAKE_NIX_GCROOT_SNAPSHOT_LOG"
            fi
            if [ "${FAKE_NIX_DRY_RUN_OUTPUT+SET}" = "SET" ]; then
                printf '%s' "$FAKE_NIX_DRY_RUN_OUTPUT" >&2
            else
                cat >&2 <<'EOF'
warning: Git tree is dirty
these 3 derivations will be built:
  /nix/store/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-libfoo-1.0.drv!out,dev
  /nix/store/bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb-toplevel-1.0.drv (outputs: out)
  /nix/store/cccccccccccccccccccccccccccccccc-kernel-6.18.drv (big-parallel)
these 3 paths will be fetched (1.25 MiB download, 4.50 MiB unpacked):
  /nix/store/11111111111111111111111111111111-dep-a
  /nix/store/22222222222222222222222222222222-dep-b
  /nix/store/33333333333333333333333333333333-dep-c
EOF
            fi
            exit 0
        fi

        # `resolve_out_path`: `--max-jobs 0 --option builders "" --option substitute false --out-link <link> --print-out-paths`
        if [ "$max_jobs" = "0" ] && [ "$is_print_out_paths" -eq 1 ]; then
            if [ "$saw_builders_empty" -ne 1 ] || [ "$saw_substitute_false" -ne 1 ] || [ -z "$out_link" ]; then
                printf 'error: resolve_out_path missing required flags\n' >&2
                exit 2
            fi
            if [ -n "${FAKE_NIX_GCROOT_SNAPSHOT_LOG:-}" ] && [ -n "${FAKE_NIX_GCROOT_DIR:-}" ]; then
                {
                    printf 'stage=resolve_out_path\n'
                    if [ -d "$FAKE_NIX_GCROOT_DIR" ]; then
                        for entry in "$FAKE_NIX_GCROOT_DIR"/gcroot-*; do
                            if [ -L "$entry" ]; then
                                printf 'link=%s -> %s\n' "$(basename "$entry")" "$(readlink "$entry")"
                            fi
                        done
                    fi
                } >> "$FAKE_NIX_GCROOT_SNAPSHOT_LOG"
            fi
            resolved="${FAKE_NIX_RESOLVED_OUT:-/nix/store/99999999999999999999999999999999-nixos-system-resolved}"
            ln -s "$resolved" "$out_link"
            printf '%s\n' "$resolved"
            exit 0
        fi

        # `pin_drv_path`: bare `/nix/store/....drv` (no `^`/`!`) under `--max-jobs 0 --option builders "" --option substitute false --out-link <link>`
        if [ "$max_jobs" = "0" ] && [ "$prefetch_count" -eq 1 ]; then
            case "$target" in
                *^*) ;;
                *!*) ;;
                *.drv)
                    if [ "$saw_builders_empty" -ne 1 ] || [ "$saw_substitute_false" -ne 1 ] || [ -z "$out_link" ]; then
                        printf 'error: pin_drv_path missing required hardening flags\n' >&2
                        exit 2
                    fi
                    if [ -n "${FAKE_NIX_PIN_SLEEP:-}" ]; then
                        sleep "$FAKE_NIX_PIN_SLEEP"
                    fi
                    if [ -n "${FAKE_NIX_PIN_FAIL_ONCE_MARKER:-}" ] && [ ! -e "$FAKE_NIX_PIN_FAIL_ONCE_MARKER" ]; then
                        : > "$FAKE_NIX_PIN_FAIL_ONCE_MARKER"
                        printf "error: path '%s' is not valid\n" "$target" >&2
                        exit 1
                    fi
                    if [ -n "${FAKE_NIX_PIN_FAIL_DRV:-}" ] && [ "$target" = "$FAKE_NIX_PIN_FAIL_DRV" ]; then
                        printf "error: path '%s' is not valid\n" "$target" >&2
                        exit 1
                    fi
                    printf "warning: The interpretation of store paths arguments ending in '.drv' recently changed.\n" >&2
                    if [ -n "${FAKE_NIX_PIN_WRONG_TARGET:-}" ]; then
                        ln -s "$FAKE_NIX_PIN_WRONG_TARGET" "$out_link"
                    else
                        ln -s "$target" "$out_link"
                    fi
                    exit 0
                    ;;
            esac
        fi

        if [ "$max_jobs" = "0" ]; then
            if [ "$saw_builders_empty" -ne 1 ]; then
                printf 'error: prefetch_substitutes missing builder isolation flags\n' >&2
                exit 2
            fi
            if [ -n "${FAKE_NIX_PREFETCH_LOG:-}" ]; then
                printf 'batch=%s %s\n' "$prefetch_count" "$prefetch_paths" >> "$FAKE_NIX_PREFETCH_LOG"
            fi
            if [ -n "${FAKE_NIX_PREFETCH_FAIL_BATCH:-}" ] && [ -n "${FAKE_NIX_PREFETCH_LOG:-}" ]; then
                cur_batch=$(wc -l < "$FAKE_NIX_PREFETCH_LOG" | tr -d ' ')
                if [ "$cur_batch" = "$FAKE_NIX_PREFETCH_FAIL_BATCH" ]; then
                    if [ -n "$out_link" ]; then
                        first_path=$(printf '%s\n' "$prefetch_paths" | awk '{print $1}')
                        ln -s "$first_path" "$out_link"
                    fi
                    printf 'error: simulated substitute download failure in batch %s\n' "$cur_batch" >&2
                    exit 1
                fi
            fi
            if [ -n "$out_link" ]; then
                idx=0
                for p in $prefetch_paths; do
                    if [ "$idx" -eq 0 ]; then
                        ln -s "$p" "$out_link"
                    else
                        ln -s "$p" "${out_link}-${idx}"
                    fi
                    idx=$((idx + 1))
                done
            fi
            if [ -n "${FAKE_NIX_PREFETCH_SLEEP:-}" ]; then
                sleep "$FAKE_NIX_PREFETCH_SLEEP"
            fi
            exit 0
        fi

        if [ "$max_jobs" != "1" ] || [ "$saw_builders_empty" -ne 1 ]; then
            printf 'error: run_build missing worker isolation flags\n' >&2
            exit 2
        fi
        if [ -n "${FAKE_NIX_GCROOT_SNAPSHOT_LOG:-}" ] && [ -n "${FAKE_NIX_GCROOT_DIR:-}" ]; then
            {
                printf 'stage=run_build\n'
                if [ -d "$FAKE_NIX_GCROOT_DIR" ]; then
                    for entry in "$FAKE_NIX_GCROOT_DIR"/gcroot-*; do
                        if [ -L "$entry" ]; then
                            printf 'link=%s -> %s\n' "$(basename "$entry")" "$(readlink "$entry")"
                        fi
                    done
                fi
            } >> "$FAKE_NIX_GCROOT_SNAPSHOT_LOG"
        fi

        drv="${target%%^*}"
        drv="${drv%%!*}"
        requested_outs=""
        case "$target" in
            *^*) requested_outs="${target#*^}" ;;
        esac

        case "$drv" in
            *ring-overflow*)
                printf '@nix {"action":"start","fields":["%s","",1,1],"id":202,"text":"building '\''%s'\''","type":105}\n' "$drv" "$drv" >&2
                printf '@nix {"action":"result","fields":["buildPhase"],"id":202,"type":104}\n' >&2
                awk 'BEGIN {
                    pad = "";
                    for (j = 0; j < 1000; j++) pad = pad "x";
                    for (i = 0; i < 360; i++) {
                        printf "@nix {\"action\":\"result\",\"fields\":[\"%04d:%s\"],\"id\":202,\"type\":101}\n", i, pad;
                    }
                    printf "@nix {\"action\":\"result\",\"fields\":[\"FINAL_SENTINEL_LINE\"],\"id\":202,\"type\":101}\n";
                }' >&2
                printf '@nix {"action":"stop","id":202}\n' >&2
                exit 0
                ;;

            *hang-ignore-term*)
                trap '' TERM
                sleep 60 &
                gc_pid=$!
                if [ -n "${FAKE_NIX_GRANDCHILD_PID:-}" ]; then
                    printf '%s\n' "$gc_pid" > "$FAKE_NIX_GRANDCHILD_PID"
                fi
                printf '@nix {"action":"start","fields":["%s","",1,1],"id":303,"text":"building '\''%s'\''","type":105}\n' "$drv" "$drv" >&2
                printf '@nix {"action":"result","fields":["buildPhase"],"id":303,"type":104}\n' >&2
                wait "$gc_pid" || true
                exit 0
                ;;

            *hang-graceful-term*)
                on_term() {
                    printf '@nix {"action":"result","fields":["CLEAN_TERM_SHUTDOWN"],"id":304,"type":101}\n' >&2
                    exit 143
                }
                trap on_term TERM
                printf '@nix {"action":"start","fields":["%s","",1,1],"id":304,"text":"building '\''%s'\''","type":105}\n' "$drv" "$drv" >&2
                printf '@nix {"action":"result","fields":["buildPhase"],"id":304,"type":104}\n' >&2
                while :; do
                    sleep 0.05
                done
                ;;

            *fail-compile*)
                printf '@nix {"action":"start","fields":["%s","",1,1],"id":404,"text":"building '\''%s'\''","type":105}\n' "$drv" "$drv" >&2
                printf '@nix {"action":"result","fields":["buildPhase"],"id":404,"type":104}\n' >&2
                printf '@nix {"action":"result","fields":["error: undefined reference to foo"],"id":404,"type":101}\n' >&2
                printf '@nix {"action":"stop","id":404}\n' >&2
                exit 1
                ;;

            *rocm-build*)
                printf '@nix {"action":"start","fields":["%s","",1,1],"id":505,"text":"building '\''%s'\''","type":105}\n' "$drv" "$drv" >&2
                printf '@nix {"action":"result","fields":["buildPhase"],"id":505,"type":104}\n' "$drv" "$drv" >&2
                printf '@nix {"action":"result","fields":["/nix/store/0123456789abcdef0123456789abcdef-clr-6.3.2/bin/hipcc --offload-arch=gfx1100 -c gemm.hip -lrocblas"],"id":505,"type":101}\n' >&2
                printf '@nix {"action":"stop","id":505}\n' >&2
                exit 0
                ;;

            *)
                printf '@nix {"action":"start","fields":["/nix/store/ffffffffffffffffffffffffffffffff-sibling.drv","",1,1],"id":999,"text":"building '\''/nix/store/ffffffffffffffffffffffffffffffff-sibling.drv'\''","type":105}\n' "$drv" "$drv" >&2
                printf '@nix {"action":"result","fields":["checkPhase"],"id":999,"type":104}\n' >&2
                printf '@nix {"action":"result","fields":["nvcc -c sibling-only.cu"],"id":999,"type":101}\n' >&2

                printf '@nix {"action":"start","fields":["%s","",1,1],"id":101,"text":"building '\''%s'\''","type":105}\n' "$drv" "$drv" >&2
                printf '@nix {"action":"result","fields":["unpackPhase"],"id":101,"type":104}\n' >&2
                printf '@nix {"action":"result","fields":["unpacking source archive"],"id":101,"type":101}\n' >&2
                sleep 0.08

                printf '@nix {"action":"result","fields":["buildPhase"],"id":101,"type":104}\n' >&2
                printf '@nix {"action":"result","fields":["Running phase: buildPhase"],"id":101,"type":101}\n' >&2
                printf '@nix {"action":"result","fields":["clang++ -flto -fuse-ld=lld -o app main.o"],"id":101,"type":101}\n' >&2
                sleep 0.10

                printf 'warning: plain non-json stderr line\n' >&2
                printf '@nix {"action":"result","fields":["installPhase"],"id":101,"type":104}\n' >&2
                printf '@nix {"action":"result","fields":["installing binaries"],"id":101,"type":101}\n' >&2
                sleep 0.05

                if [ -n "$out_link" ]; then
                    ln -s "/nix/store/88888888888888888888888888888888-built-out" "$out_link"
                    case ",$requested_outs," in
                        *,dev,*)
                            ln -s "/nix/store/88888888888888888888888888888889-built-dev" "${out_link}-dev"
                            ;;
                    esac
                fi

                printf '@nix {"action":"stop","id":101}\n' >&2
                exit 0
                ;;
        esac
        ;;

    *)
        printf 'error: unknown fake-nix subcommand: %s\n' "$subcmd" >&2
        exit 2
        ;;
esac
