"""Run the certified consumer ISR recovery against three disposable brokers."""

import argparse
from concurrent.futures import ThreadPoolExecutor
import json
import os
import shutil
from pathlib import Path
import subprocess
import time
import uuid


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--artifacts", type=Path, required=True)
    parser.add_argument("--docker-context")
    parser.add_argument("--small", action="store_true")
    parser.add_argument("--distributed", action="store_true", help="six brokers with disjoint offsets replica assignments")
    parser.add_argument("--broker-binary", type=Path, help="previous Linux broker binary for a controlled comparison")
    parser.add_argument("--steady-label", help="run the steady workload after recovery, without tracing or injected crashes")
    parser.add_argument("--steady-allow-quiet-compaction", action="store_true",
                        help="measure healthy foreground throughput even if no compaction work occurs in the sampled window")
    parser.add_argument("--soak-seconds", type=int, default=0, help="sustained concurrent writes, compaction and leader moves")
    parser.add_argument("--profile", action="store_true", help="collect loopback pprof from an instrumented test binary")
    parser.add_argument("--keep", action="store_true", help="retain the test containers and volumes")
    args = parser.parse_args()
    if args.soak_seconds and (not args.steady_label or args.soak_seconds < 60):
        parser.error("sustained mode requires --steady-label and at least 60 seconds")
    if args.profile and not args.soak_seconds:
        parser.error("--profile requires sustained mode")
    if args.steady_label and args.distributed:
        parser.error("steady comparison uses the three-broker shared-assignment fixture")
    root = Path(__file__).resolve().parents[2]
    artifacts = args.artifacts.resolve()
    artifacts.mkdir(parents=True, exist_ok=True)
    prefix = "cursus-isr-process-" + uuid.uuid4().hex[:10]
    network = prefix + "-net"
    names = [f"{prefix}-broker-{i}" for i in range(1, 7 if args.distributed else 4)]
    image = prefix + ":test"
    docker = ["docker"]
    if args.docker_context:
        docker += ["--context", args.docker_context]

    def run(*command, log=None, check=True):
        if log:
            with (artifacts / log).open("wb") as output:
                return subprocess.run(command, stdout=output, stderr=subprocess.STDOUT, check=check)
        result = subprocess.run(command, check=False, capture_output=True, text=True, timeout=60)
        if check and result.returncode:
            raise RuntimeError(f"{command[0]} failed ({result.returncode}): {result.stderr.strip()}")
        return result

    environment = {**os.environ, "GOOS": "linux", "GOARCH": "amd64", "CGO_ENABLED": "0"}
    if args.broker_binary:
        shutil.copyfile(args.broker_binary, artifacts / "broker")
    else:
        subprocess.run(["go", "build", "-o", str(artifacts / "broker"), "./cmd/broker"],
                       cwd=root, env=environment, check=True)
    subprocess.run(["go", "test", "-c", "./pkg/cluster/replication/fsm", "-o", str(artifacts / "process.test")],
                   cwd=root, env=environment, check=True)
    run(*docker, "build", "--platform=linux/amd64", "--pull=false", "-f",
        str(root / "test/e2e-cluster/Dockerfile.consumer-empty-isr-process"), "-t", image,
        str(root / "test/e2e-cluster"), log="image-build.log")

    binaries = ["--mount", f"type=bind,source={artifacts},target=/tests,readonly"]
    volumes = [item for i, name in enumerate(names, 1) for item in (
        "--mount", f"type=volume,source={name},target=/fixture/broker-{i}")]
    scale = [] if args.small else ["-e", "RUN_CONSUMER_EMPTY_ISR_INCIDENT_SCALE=1"]
    if args.distributed:
        scale += ["-e", "CURSUS_PROCESS_DISTRIBUTED=1"]

    def phase(mode, expected=None):
        env = ["-e", "CURSUS_PROCESS_VERIFY_PHASE=" + mode]
        if expected is not None:
            env += ["-e", "CURSUS_PROCESS_EXPECTED_CUT=" + json.dumps(expected, separators=(",", ":"))]
        log = f"network-{mode}.log"
        run(*docker, "run", "--rm", "--network", network, "--pull", "never", *binaries,
            *scale, *env, image, "/bin/sh", "-ec",
            "cp /tests/process.test /tmp/process.test; chmod +x /tmp/process.test; "
            "/tmp/process.test -test.run=^TestVerifyConsumerEmptyISRProcessNetwork$ -test.v -test.timeout=12m",
            log=log)
        for line in (artifacts / log).read_text().splitlines():
            if "PROCESS_CUT=" in line:
                return json.loads(line.split("PROCESS_CUT=", 1)[1])
        raise RuntimeError(f"missing verified committed cut in {log}")

    def sample(label):
        # Physical block accounting and process lifetime peak RSS are distinct
        # from logical recovery counters. The logs contain only numeric metrics.
        result = {}
        for i, name in enumerate(names, 1):
            io = run(*docker, "exec", name, "/bin/sh", "-ec",
                     'for process in /proc/[0-9]*; do [ -r "$process/comm" ] || continue; read -r name < "$process/comm" || continue; if [ "$name" = broker ]; then cat "$process/io"; grep -E "^Vm(HWM|RSS):" "$process/status"; break; fi; done',
                     check=False)
            result[f"broker-{i}"] = io.stdout
            metrics = run(*docker, "exec", name, "curl", "-fsS", "--max-time", "3",
                          "http://localhost:9100/metrics", check=False)
            selected = [line for line in metrics.stdout.splitlines()
                        if line.startswith(("cursus_recovery_work_total", "cursus_recovery_attempts_total",
                                            "cursus_empty_isr_proof_attempts_total", "cursus_consumer_empty_isr_replay_cache_total",
                                            "cursus_consumer_history_", "cursus_broker_command_",
                                            "cursus_broker_replication_retries_total", "process_cpu_seconds_total",
                                            "process_resident_memory_bytes", "go_memstats_heap_alloc_bytes"))]
            result[f"broker-{i}-metrics"] = selected
            stats = run(*docker, "exec", name, "sh", "-c",
                        'for f in /sys/fs/cgroup/cpu.stat /sys/fs/cgroup/memory.current /sys/fs/cgroup/io.stat '
                        '/sys/fs/cgroup/cpu/cpu.stat /sys/fs/cgroup/cpuacct/cpuacct.usage '
                        '/sys/fs/cgroup/memory/memory.usage_in_bytes /sys/fs/cgroup/blkio/blkio.throttle.io_service_bytes; '
                        'do if [ -r "$f" ]; then printf "%s\n" "$f"; cat "$f"; fi; done', check=False)
            result[f"broker-{i}-cgroup"] = stats.stdout
        (artifacts / f"measurement-{label}.json").write_text(json.dumps(result, indent=2))

    config_path = root / "test/cluster/config.yaml"
    if args.steady_label:
        config_path = artifacts / "steady-config.yaml"
        config = (root / "test/cluster/config.yaml").read_text() + "\nlog_compaction_check_interval_ms: 1000\n"
        if not args.soak_seconds:
            # Keep the quiet direct-route control stationary. Sustained mode
            # exercises automatic preferred movement as well as clean elections.
            config += "leader_rebalance_enabled: false\n"
        config_path.write_text(config)

    completed = False
    try:
        run(*docker, "network", "create", "--internal", network)
        for name in names:
            run(*docker, "volume", "create", name)
        run(*docker, "run", "--rm", "--network", "none", "--pull", "never", *binaries,
            *volumes, *scale, "-e", "RUN_CONSUMER_EMPTY_ISR_PROCESS_FIXTURE=1", image,
            "/bin/sh", "-ec",
            "cp /tests/process.test /tmp/process.test; chmod +x /tmp/process.test; "
            "/tmp/process.test -test.run=^TestStageConsumerEmptyISRProcessFixture$ -test.v -test.timeout=15m",
            log="stage.log")

        for i, name in enumerate(names, 1):
            launch = ("cp /tests/broker /tmp/broker; chmod +x /tmp/broker; exec /tmp/broker" if args.steady_label else
                      "cp /tests/broker /tmp/broker; chmod +x /tmp/broker; "
                      "exec strace -f -s 0 -qq -tt -T -e trace=pread64,pwrite64,fsync,fdatasync "
                      "-e inject=pread64:delay_enter=5ms:when=1+8 -e inject=pwrite64:delay_enter=5ms:when=1+8 "
                      "-e inject=fsync:delay_enter=20ms -e inject=fdatasync:delay_enter=20ms "
                      "-o /data/process-trace-$(date +%s).log /tmp/broker")
            limits = ["--cpus", "1", "--memory", "1g"] if args.steady_label else []
            run(*docker, "run", "-d", "--pull", "never", *limits, "--name", name, "--network", network,
                "--network-alias", f"broker-{i}", "--cap-add", "SYS_PTRACE", *binaries,
                "--mount", f"type=volume,source={name},target=/data",
                "--mount", f"type=bind,source={config_path},target=/config.yaml,readonly",
                "-e", "CONFIG_PATH=/config.yaml", "-e", "LOG_DIR=/data",
                "-e", f"ADVERTISED_HOST=broker-{i}", "-e", "BOOTSTRAP_CLUSTER=false",
                "-e", "CONSUMER_EMPTY_ISR_RECOVERY_ENABLED=true", "-e", f"CONSUMER_HISTORY_COMPACTION_ENABLED={str(bool(args.steady_label)).lower()}",
                "-e", "DISK_MIN_FREE_PERCENT=0", "-e", "LOG_SEGMENT_BYTES=65536", "-e", "LOG_LEVEL=info",
                image, "/bin/sh", "-ec", launch)
        for attempt in range(0 if args.steady_label else 2):
            deadline = time.monotonic() + 60
            while True:
                live = run(*docker, "exec", names[1], "curl", "-fsS", "--max-time", "2",
                           "http://localhost:9080/live", check=False)
                if live.returncode == 0:
                    break
                if time.monotonic() >= deadline:
                    raise RuntimeError("lagging broker never became live")
                time.sleep(1)
            ready = run(*docker, "exec", names[1], "curl", "-s", "-w", " HTTP=%{http_code}",
                        "http://localhost:9080/ready")
            with (artifacts / "crashes.log").open("a") as output:
                output.write(f"before crash {attempt + 1}: {live.stdout} {ready.stdout}\n")
            if "HTTP=503" not in ready.stdout:
                raise RuntimeError("restart must occur while the lagging broker is recovering")
            run(*docker, "kill", names[1])
            run(*docker, "start", names[1])

        recovery_started = time.monotonic()
        sample("before-recovery")
        phase("initial")
        (artifacts / "recovery-wall-seconds.txt").write_text(f"{time.monotonic() - recovery_started:.3f}\n")
        sample("after-recovery")
        if args.steady_label:
            if args.soak_seconds:
                def collect_profiles():
                    time.sleep(15)
                    def collect(name, i):
                        for kind in ("profile?seconds=30", "mutex", "block", "heap", "goroutine"):
                            suffix = kind.split("?")[0]
                            run(*docker, "exec", name, "curl", "-fsS", "--max-time", "40",
                                "http://localhost:6060/debug/pprof/" + kind, log=f"broker-{i}-{suffix}.pprof")
                    with ThreadPoolExecutor(max_workers=len(names)) as profiles:
                        list(profiles.map(lambda pair: collect(*pair), zip(names, range(1, len(names)+1))))

                sample("before-soak")
                with ThreadPoolExecutor(max_workers=1) as profiles:
                    profile_task = profiles.submit(collect_profiles) if args.profile else None
                    workload = run(*docker, "run", "--rm", "--network", network, "--pull", "never", *binaries,
                        *scale, "-e", "CURSUS_PROCESS_SOAK_SECONDS=" + str(args.soak_seconds),
                        image, "/bin/sh", "-ec",
                        "cp /tests/process.test /tmp/process.test; chmod +x /tmp/process.test; "
                        "/tmp/process.test -test.run=^TestConsumerEmptyISRProcessSustained$ -test.v -test.timeout="
                        + str(args.soak_seconds + 240) + "s", log="soak.log", check=False)
                    if profile_task:
                        profile_task.result()
                sample("after-soak")
                ledger = None
                for line in (artifacts / "soak.log").read_text().splitlines():
                    if "PROCESS_SOAK_LEDGER=" in line:
                        ledger = json.loads(line.split("PROCESS_SOAK_LEDGER=", 1)[1])
                for i, name in enumerate(names, 1):
                    run(*docker, "logs", name, log=f"broker-{i}-soak.log", check=False)
                if ledger is None:
                    raise RuntimeError("sustained workload did not establish its committed ledger")
                encoded = json.dumps(ledger, separators=(",", ":"))
                (artifacts / "soak-ledger.json").write_text(encoded)
                for name in names:
                    run(*docker, "kill", name)
                for name in names:
                    run(*docker, "start", name)
                run(*docker, "run", "--rm", "--network", network, "--pull", "never", *binaries, *scale,
                    "-e", "CURSUS_PROCESS_SOAK_VERIFY=restart", "-e", "CURSUS_PROCESS_SOAK_LEDGER=" + encoded,
                    image, "/bin/sh", "-ec",
                    "cp /tests/process.test /tmp/process.test; chmod +x /tmp/process.test; "
                    "/tmp/process.test -test.run=^TestVerifyConsumerEmptyISRProcessSustainedRestart$ -test.v -test.timeout=7m",
                    log="soak-restart.log")
                sample("after-restart")
                for name in names:
                    run(*docker, "stop", "--time", "15", name)
                run(*docker, "run", "--rm", "--network", "none", "--pull", "never", *binaries, *volumes, *scale,
                    "-e", "CURSUS_PROCESS_SOAK_VERIFY=storage", "-e", "CURSUS_PROCESS_SOAK_LEDGER=" + encoded,
                    image, "/bin/sh", "-ec",
                    "cp /tests/process.test /tmp/process.test; chmod +x /tmp/process.test; "
                    "/tmp/process.test -test.run=^TestVerifyConsumerEmptyISRProcessSustainedStorage$ -test.v -test.timeout=7m",
                    log="soak-storage.log")
                completed = True
                if workload.returncode:
                    raise RuntimeError("sustained availability or compaction checks failed; restart/storage checks passed")
                print(f"PASS: sustained foreground, compaction, movement and storage checks; logs in {artifacts}")
                return
            time.sleep(60)
            sample("before-steady")
            run(*docker, "run", "--rm", "--network", network, "--pull", "never", *binaries,
                *scale, "-e", "CURSUS_PROCESS_STEADY_LABEL=" + args.steady_label,
                "-e", "CURSUS_PROCESS_COMPACTION_ENABLED=1",
                "-e", "CURSUS_PROCESS_STEADY_ALLOW_QUIET=" + ("1" if args.steady_allow_quiet_compaction else "0"),
                image, "/bin/sh", "-ec",
                "cp /tests/process.test /tmp/process.test; chmod +x /tmp/process.test; "
                "/tmp/process.test -test.run=^TestConsumerEmptyISRProcessSteadyPerformance$ -test.v -test.timeout=8m",
                log="steady.log")
            sample("after-steady")
            completed = True
            print(f"PASS: steady comparison {args.steady_label}; logs in {artifacts}")
            return
        committed = phase("write")
        for name in names:
            run(*docker, "kill", name)
        for name in names:
            run(*docker, "start", name)
        phase("restart", committed)
        sample("after-restart")
        for i, name in enumerate(names, 1):
            run(*docker, "logs", name, log=f"broker-{i}.log")
            run(*docker, "exec", name, "/bin/sh", "-ec",
                'for op in pread64 pwrite64 fsync fdatasync; do printf "%s " "$op"; '
                'grep -h "(DELAYED)" /data/process-trace-*.log | grep -c "$op(" || true; done',
                log=f"broker-{i}-delays.log")
            delays = dict(line.split() for line in (artifacts / f"broker-{i}-delays.log").read_text().splitlines())
            if int(delays["pread64"]) == 0 or int(delays["fsync"]) == 0:
                raise RuntimeError(f"broker {i} did not observe both read and sync latency injection")
            run(*docker, "stop", "--time", "15", name)
        run(*docker, "run", "--rm", "--network", "none", "--pull", "never", *binaries,
            *volumes, *scale, "-e", "RUN_CONSUMER_EMPTY_ISR_PROCESS_STORAGE=1",
            "-e", "CURSUS_PROCESS_EXPECTED_CUT=" + json.dumps(committed, separators=(",", ":")), image,
            "/bin/sh", "-ec",
            "cp /tests/process.test /tmp/process.test; chmod +x /tmp/process.test; "
            "/tmp/process.test -test.run=^TestVerifyConsumerEmptyISRProcessStorage$ -test.v -test.timeout=7m",
            log="storage.log")
        completed = True
        print(f"PASS: process recovery and durable state checks; logs in {artifacts}")
    finally:
        if completed and not args.keep:
            for name in names:
                run(*docker, "rm", "-f", name, check=False)
                run(*docker, "volume", "rm", name, check=False)
            run(*docker, "network", "rm", network, check=False)
            run(*docker, "image", "rm", image, check=False)
        else:
            print(f"Isolated fixture retained for inspection: {prefix}")


if __name__ == "__main__":
    main()
