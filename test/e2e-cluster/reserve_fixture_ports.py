"""Keep shifted Compose host ports out of the Linux runner's ephemeral pool."""

import argparse
import json
from pathlib import Path
import subprocess


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("offset", type=int, nargs="+")
    args = parser.parse_args()

    compose_file = Path(__file__).with_name("docker-compose.yml")
    config = json.loads(
        subprocess.check_output(
            ["docker", "compose", "-f", str(compose_file), "config", "--format", "json"]
        )
    )
    base_ports = {
        int(mapping["published"])
        for service in config["services"].values()
        for mapping in service.get("ports", [])
        if "published" in mapping
    }
    ports = sorted({port + offset for offset in args.offset for port in base_ports})
    if not ports or ports[0] < 1 or ports[-1] > 65535:
        parser.error("fixture ports must be in the range 1-65535")

    setting = "net.ipv4.ip_local_reserved_ports"
    existing = subprocess.check_output(["sysctl", "-n", setting], text=True).strip()
    reserved = ",".join(filter(None, (existing, ",".join(map(str, ports)))))
    subprocess.run(["sudo", "sysctl", "-w", f"{setting}={reserved}"], check=True)


if __name__ == "__main__":
    main()
