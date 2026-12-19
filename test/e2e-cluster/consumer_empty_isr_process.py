"""Run the certified consumer ISR recovery against three disposable brokers."""

import argparse
import json
import os
from pathlib import Path
import subprocess
import time
import uuid


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--artifacts", type=Path, required=True)
    parser.add_argument("--docker-context")
    parser.add_argument("--small", action="store_true")
    parser.add_argument("--keep", action="store_true", help="retain the test containers and volumes")
    args = parser.parse_args()
    root = Path(__file__).resolve().parents[2]
    artifacts = args.artifacts.resolve()
    artifacts.mkdir(parents=True, exist_ok=True)
    prefix = "cursus-isr-process-" + uuid.uuid4().hex[:10]
    network = prefix + "-net"
    names = [f"{prefix}-broker-{i}" for i in range(1, 4)]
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
            run(*docker, "run", "-d", "--pull", "never", "--name", name, "--network", network,
                "--network-alias", f"broker-{i}", "--cap-add", "SYS_PTRACE", *binaries,
                "--mount", f"type=volume,source={name},target=/data",
                "--mount", f"type=bind,source={root / 'test/cluster/config.yaml'},target=/config.yaml,readonly",
                "-e", "CONFIG_PATH=/config.yaml", "-e", "LOG_DIR=/data",
                "-e", f"ADVERTISED_HOST=broker-{i}", "-e", "BOOTSTRAP_CLUSTER=false",
                "-e", "CONSUMER_EMPTY_ISR_RECOVERY_ENABLED=true", "-e", "CONSUMER_HISTORY_COMPACTION_ENABLED=false",
                "-e", "DISK_MIN_FREE_PERCENT=0", "-e", "LOG_SEGMENT_BYTES=65536", "-e", "LOG_LEVEL=info",
                image, "/bin/sh", "-ec",
                "cp /tests/broker /tmp/broker; chmod +x /tmp/broker; "
                "exec strace -f -s 0 -qq -tt -T -e trace=pread64,pwrite64,fsync,fdatasync "
                "-e inject=pread64:delay_enter=5ms:when=1+8 -e inject=pwrite64:delay_enter=5ms:when=1+8 "
                "-e inject=fsync:delay_enter=20ms -e inject=fdatasync:delay_enter=20ms "
                "-o /data/process-trace-$(date +%s).log /tmp/broker")
        for attempt in range(2):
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

        phase("initial")
        committed = phase("write")
        for name in names:
            run(*docker, "kill", name)
        for name in names:
            run(*docker, "start", name)
        phase("restart", committed)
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
