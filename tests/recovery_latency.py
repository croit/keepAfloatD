#!/usr/bin/env python3
"""Measure a pinned daemon's recovery on disposable Docker namespaces."""
import argparse
import hashlib
import ipaddress
import json
import os
from pathlib import Path
import secrets
import signal
import subprocess
import time

NODE = """
import http.server,json,os,signal,socket,subprocess,sys,threading,time
from pathlib import Path
root=Path('/case')
node=int(sys.argv[1])
config=str(root/('node-'+str(node)+'.json'))
binary='/case/keepafloatd'
class Handler(http.server.BaseHTTPRequestHandler):
    def do_GET(self):
        self.send_response(200);self.end_headers();self.wfile.write(str(node).encode())
    def log_message(self,*args): pass
threading.Thread(target=http.server.HTTPServer(('0.0.0.0',18080),Handler).serve_forever,daemon=True).start()
notify=socket.socket(socket.AF_UNIX,socket.SOCK_DGRAM)
notify.bind(str(root/('notify-'+str(node)+'.sock')))
def statuses():
    with (root/('status-'+str(node)+'.jsonl')).open('a',buffering=1) as log:
        while True:
            data=notify.recv(4096).decode()
            log.write(json.dumps({'at':time.monotonic(),'message':data})+'\\n')
threading.Thread(target=statuses,daemon=True).start()
env=dict(os.environ,NOTIFY_SOCKET=str(root/('notify-'+str(node)+'.sock')),RUST_LOG='info',NO_COLOR='1')
with (root/('daemon-'+str(node)+'.log')).open('a',buffering=1) as log:
    def observe_health():
        with Path(log.name).open() as source, (root/('health-'+str(node)+'.jsonl')).open('a',buffering=1) as observed:
            while True:
                line=source.readline()
                if not line:
                    time.sleep(.02)
                elif 'effective local health became ' in line:
                    observed.write(json.dumps({'at':time.monotonic(),'message':line.strip()})+'\\n')
    threading.Thread(target=observe_health,daemon=True).start()
    process=None
    while True:
        if (root/('hold-supervisor-'+str(node))).exists():
            (root/('held-supervisor-'+str(node))).touch()
            time.sleep(.1)
            continue
        (root/('held-supervisor-'+str(node))).unlink(missing_ok=True)
        stopped=(root/('stop-'+str(node))).exists()
        if process is not None and (stopped or process.poll() is not None):
            if process.poll() is None:
                process.send_signal(signal.SIGTERM)
                process.wait(timeout=180)
            subprocess.run([binary,'--cleanup-only','-c',config],stdout=log,stderr=log,env=env,check=True,timeout=180)
            process=None
        if stopped and process is None:
            (root/('stopped-'+str(node))).touch()
        if process is None and not stopped:
            (root/('stopped-'+str(node))).unlink(missing_ok=True)
            process=subprocess.Popen([binary,'-c',config],stdout=log,stderr=log,env=env)
            (root/('pid-'+str(node))).write_text(str(process.pid))
            with (root/('boots-'+str(node)+'.jsonl')).open('a') as boot:
                boot.write(json.dumps({'at':time.monotonic(),'pid':process.pid})+'\\n')
        time.sleep(.1)
"""

PROBE = """
import concurrent.futures,json,sys,urllib.request
def probe(address):
    try:
        client=urllib.request.build_opener(urllib.request.ProxyHandler({}))
        with client.open('http://'+address+':18080/',timeout=.4) as response:
            return address,int(response.read())
    except (OSError,ValueError): return address,None
with concurrent.futures.ThreadPoolExecutor(max_workers=10) as pool:
    print(json.dumps(dict(pool.map(probe,json.loads(sys.argv[1])))))
"""


class Campaign:
    def __init__(self, args):
        self.args = args
        self.out = Path(args.out).resolve()
        self.out.mkdir(parents=True, exist_ok=False)
        self.prefix = "kaf-latency-" + secrets.token_hex(5)
        self.containers = []
        self.node_containers = {}
        self.network = None
        self.rows = []
        self.events = {}
        binary = Path(args.binary).resolve()
        (self.out / "keepafloatd").write_bytes(binary.read_bytes())
        (self.out / "keepafloatd").chmod(0o755)
        (self.out / "node.py").write_text(NODE)
        self.report = {
            "passed": False,
            "source_id": args.source_id,
            "binary_sha256": hashlib.sha256(binary.read_bytes()).hexdigest(),
            "requested_image": args.image,
            "scenario": "full" if args.full else "cold-start",
            "independent_expiry": args.expiry,
            "clock": "host monotonic; containers share the kernel clock",
            "sample_period_target_seconds": 1,
            "events": self.events,
        }

    def docker(self, *args, timeout=20):
        result = subprocess.run(
            ["docker", *map(str, args)], capture_output=True, text=True, timeout=timeout
        )
        if result.returncode:
            raise RuntimeError("docker " + " ".join(map(str, args[:3])) + ": " + result.stderr)
        return (result.stdout + (result.stderr if args[0] == "logs" else "")).strip()

    def start_container(self, name, *args):
        container = self.docker("create", "--name", name, *args)
        self.containers.append(container)
        self.docker("start", container)

    def setup(self):
        self.report["image_id"] = json.loads(self.docker("image", "inspect", self.args.image))[0]["Id"]
        network = self.prefix + "-net"
        self.docker("network", "create", "--internal", network)
        self.network = network
        details = json.loads(self.docker("network", "inspect", self.network))[0]
        subnet = ipaddress.ip_network(details["IPAM"]["Config"][0]["Subnet"])
        if subnet.version != 4 or subnet.num_addresses < 256:
            raise RuntimeError("qualification needs a private IPv4 network with at least 256 addresses")
        self.ips = {node: str(subnet.network_address + 10 + node) for node in range(1, 4)}
        self.vips = [str(subnet.network_address + 100 + index) for index in range(10)]
        secret = secrets.token_hex(32)
        for node, ip in self.ips.items():
            config = {
                "node_id": node,
                "raft_listen": ip + ":45000",
                "client_submit_listen": ip + ":45001",
                "peers": [
                    {"id": peer, "raft_address": address + ":45000", "client_submit_address": address + ":45001"}
                    for peer, address in self.ips.items()
                ],
                "vips": [{"address": address + "/32", "interface": "eth0"} for address in self.vips],
                "health": {
                    "command": ["/bin/sh", "-c", "test ! -e /case/unhealthy-" + str(node)],
                    "interval_ms": 2000, "timeout_ms": 5000, "stale_secs": 10,
                },
                "raft": {"election_timeout_min_ms": 400, "election_timeout_max_ms": 800, "heartbeat_interval_ms": 250},
                "cluster_secret": secret, "dry_run": False,
            }
            path = self.out / ("node-" + str(node) + ".json")
            path.write_text(json.dumps(config))
            path.chmod(0o600)
        self.report["config_without_secret"] = dict(config, cluster_secret="[redacted]")
        self.report["vip_count"] = len(self.vips)
        self.report["member_count"] = len(self.ips)
        for node in self.ips:
            name = self.prefix + "-" + str(node)
            self.node_containers[node] = name
            self.start_container(
                name, "--network", self.network, "--ip", self.ips[node],
                "--cap-add", "NET_ADMIN", "--cap-add", "NET_RAW",
                "-v", str(self.out) + ":/case:rw", "--entrypoint", "python3",
                self.args.image, "/case/node.py", node,
            )
        self.probe = self.prefix + "-probe"
        self.start_container(self.probe, "--network", self.network,
                    "--entrypoint", "sleep", self.args.image, "infinity")

        deadline = time.monotonic() + 10
        while not all((self.out / ("boots-" + str(node) + ".jsonl")).exists() for node in self.ips):
            if time.monotonic() >= deadline:
                raise TimeoutError("node supervisor did not report its first boot")
            time.sleep(.02)

    def addresses(self, node):
        rows = json.loads(self.docker("exec", self.prefix + "-" + str(node), "ip", "-j", "-4", "addr", "show"))
        return {address["local"] for row in rows for address in row.get("addr_info", [])}

    def sample(self):
        owners = {address: [] for address in self.vips}
        for node in self.ips:
            for address in self.addresses(node).intersection(owners):
                owners[address].append(node)
        for address, nodes in owners.items():
            if len(nodes) > 1:
                confirmed = [node for node in nodes if address in self.addresses(node)]
                if len(confirmed) > 1:
                    raise AssertionError("observed duplicate VIP " + address + " on " + str(confirmed))
        clients = json.loads(self.docker("exec", self.probe, "python3", "-c", PROBE, json.dumps(self.vips)))
        row = {"at": time.monotonic(), "owners": owners, "clients": clients}
        self.rows.append(row)
        with (self.out / "samples.jsonl").open("a") as log:
            log.write(json.dumps(row) + "\n")
        return row

    def wait(self, label, started, predicate, budget):
        deadline = time.monotonic() + budget
        last_report = 0
        while time.monotonic() < deadline:
            sample_started = time.monotonic()
            row = self.sample()
            if predicate(row):
                self.events[label] = {"started": started, "seconds": row["at"] - started, "sample": row}
                self.save()
                print(label, round(row["at"] - started, 3), flush=True)
                return row
            if time.monotonic() - last_report >= 20:
                print("waiting", label, round(time.monotonic() - started, 1), flush=True)
                last_report = time.monotonic()
            time.sleep(max(0, 1 - (time.monotonic() - sample_started)))
        raise TimeoutError(label + " exceeded its external qualification budget")

    def complete(self, row, excluded=()):
        return all(
            len(nodes) == 1 and nodes[0] not in excluded and row["clients"][address] == nodes[0]
            for address, nodes in row["owners"].items()
        )

    def first_recovered(self, row, affected, excluded=()):
        return any(len(row["owners"][address]) == 1
                   and row["owners"][address][0] not in excluded
                   and row["clients"][address] == row["owners"][address][0]
                   for address in affected)

    def distributed(self, row):
        return self.complete(row) and all(
            any(nodes == [node] for nodes in row["owners"].values()) for node in self.ips
        )

    def save(self):
        self.report["sample_count"] = len(self.rows)
        self.report["max_sample_gap_seconds"] = max(
            (right["at"] - left["at"] for left, right in zip(self.rows, self.rows[1:])), default=0
        )
        lifecycles = {}
        for node in getattr(self, "ips", {}):
            boot_file = self.out / ("boots-" + str(node) + ".jsonl")
            status_file = self.out / ("status-" + str(node) + ".jsonl")
            if boot_file.exists():
                boots = [json.loads(line) for line in boot_file.read_text().splitlines(keepends=True)
                         if line.endswith("\n")]
                statuses = [json.loads(line) for line in status_file.read_text().splitlines(keepends=True)
                            if line.endswith("\n")] if status_file.exists() else []
                health_file = self.out / ("health-" + str(node) + ".jsonl")
                health = [json.loads(line) for line in health_file.read_text().splitlines(keepends=True)
                          if line.endswith("\n")] if health_file.exists() else []
                lifecycles[str(node)] = {"boots": boots, "statuses": statuses, "health": health}
        self.report["node_lifecycles"] = lifecycles
        (self.out / "summary.json").write_text(json.dumps(self.report, indent=2))

    def wait_supervisor_hold(self):
        deadline = time.monotonic() + 5
        while not (self.out / "held-supervisor-1").exists():
            if time.monotonic() >= deadline:
                raise TimeoutError("supervisor hold acknowledgement")
            time.sleep(.02)

    def expiry_fault(self, fault):
        if fault not in ("STOP", "KILL"):
            raise ValueError("unsupported expiry fault")
        pid = (self.out / "pid-1").read_text().strip()
        if not pid.isascii() or not pid.isdigit() or int(pid) <= 1:
            raise ValueError("invalid daemon PID from the owned supervisor")
        label = "stopped-owner" if fault == "STOP" else "dead-owner"
        affected = [address for address, owners in self.rows[-1]["owners"].items() if owners == [1]]
        if not affected:
            raise ValueError("fault target owns no VIP")
        hold = self.out / "hold-supervisor-1"
        (self.out / "held-supervisor-1").unlink(missing_ok=True)
        attempted = False
        try:
            hold.touch()
            self.wait_supervisor_hold()
            started = time.monotonic()
            attempted = True
            self.docker("exec", self.prefix + "-1", "/bin/sh", "-c", "kill -" + fault + " " + pid)
            self.wait(label + "-first-client", started,
                      lambda row: self.first_recovered(row, affected, (1,)), 60)
            self.wait(label + "-without-cleanup", started,
                      lambda row: self.complete(row, (1,)), 60 - (time.monotonic() - started))
        finally:
            try:
                if attempted and fault == "STOP":
                    self.docker("exec", self.prefix + "-1", "/bin/sh", "-c",
                                "kill -CONT " + pid + " 2>/dev/null || test ! -e /proc/" + pid)
            finally:
                hold.unlink(missing_ok=True)
        self.wait(label + "-return", time.monotonic(), self.distributed, 210)

    def run(self):
        self.setup()
        started = min(json.loads((self.out / ("boots-" + str(node) + ".jsonl")).read_text().splitlines()[0])["at"]
                      for node in self.ips)
        self.wait("first-vip", started, lambda row: any(value is not None for value in row["clients"].values()), 550)
        self.wait("complete-vip-set", started, self.complete, 550 - (time.monotonic() - started))
        if self.args.full:
            started = time.monotonic()
            (self.out / "unhealthy-1").touch()
            self.wait("health-failover", started, lambda row: self.complete(row, (1,)), 45)
            (self.out / "unhealthy-1").unlink()
            self.wait("health-recovery", time.monotonic(),
                      lambda row: self.complete(row) and any(nodes == [1] for nodes in row["owners"].values()), 45)
            started = time.monotonic()
            (self.out / "stop-1").touch()
            self.wait("graceful-handoff", started, lambda row: self.complete(row, (1,)), 25)
            started = time.monotonic()
            self.docker("exec", self.prefix + "-2", "ip", "link", "set", "eth0", "down")
            self.wait("majority-loss-cleanup", started, lambda row: not any(row["owners"].values()), 45)
            started = time.monotonic()
            (self.out / "stop-1").unlink()
            self.docker("exec", self.prefix + "-2", "ip", "link", "set", "eth0", "up")
            self.wait("majority-reform", started, self.distributed, 400)
            affected = [address for address, owners in self.rows[-1]["owners"].items() if owners == [1]]
            started = time.monotonic()
            pid = (self.out / "pid-1").read_text().strip()
            if not pid.isdigit():
                raise ValueError("invalid daemon PID from the owned supervisor")
            self.docker("exec", self.prefix + "-1", "/bin/sh", "-c", "kill -KILL " + pid)
            self.wait("abrupt-first-client", started,
                      lambda row: self.first_recovered(row, affected, (1,)), 180)
            self.wait("abrupt-holder-loss", started, lambda row: self.complete(row, (1,)),
                      180 - (time.monotonic() - started))
            boots = (self.out / "boots-1.jsonl").read_text().splitlines()
            restarted = json.loads(boots[-1])["at"]
            self.wait("restarted-member-return", restarted, self.distributed,
                      300 - (time.monotonic() - restarted))
        if self.args.expiry:
            self.wait("expiry-baseline-distribution", time.monotonic(), self.distributed, 210)
            self.expiry_fault("STOP")
            self.expiry_fault("KILL")
        self.report["passed"] = True
        self.report["uniqueness_result"] = "No duplicate observed; sequential-read overlaps rechecked"
        self.save()

    def audit_final_journals(self):
        errors = []
        markers = ("VIP command timed out", "child command exceeded", "child command timed out")
        for node in getattr(self, "ips", {}):
            try:
                with (self.out / ("daemon-" + str(node) + ".log")).open(errors="replace") as log:
                    count = sum(any(marker in line for marker in markers) for line in log)
            except OSError as error:
                errors.append({"node": node, "read_error": type(error).__name__})
            else:
                if count:
                    errors.append({"node": node, "command_deadline_count": count})
        return errors

    def stop_daemons(self, timeout=365):
        # #36: keep every network namespace alive until all supervisors finish
        # their existing 180-second daemon wait and 180-second cleanup helper.
        nodes = getattr(self, "node_containers", {})
        for node in nodes:
            (self.out / ("stopped-" + str(node))).unlink(missing_ok=True)
        for node in nodes:
            (self.out / ("stop-" + str(node))).touch()
        deadline = time.monotonic() + timeout
        last_report = time.monotonic()
        while True:
            pending = [node for node in nodes if not (self.out / ("stopped-" + str(node))).exists()]
            if not pending:
                return
            for node in pending:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise TimeoutError("supervisor cleanup acknowledgement deadline")
                running = self.docker("inspect", "--format", "{{.State.Running}}", nodes[node],
                                      timeout=min(20, remaining))
                if running != "true":
                    raise RuntimeError("node " + str(node) + " supervisor exited before cleanup acknowledgement")
            if time.monotonic() - last_report >= 5:
                print("waiting for supervisor cleanup", pending, flush=True)
                last_report = time.monotonic()
            time.sleep(min(.1, max(0, deadline - time.monotonic())))

    def cleanup(self):
        try:
            self.stop_daemons()
        except (OSError, RuntimeError, subprocess.TimeoutExpired) as error:
            self.report.setdefault("cleanup_errors", []).append(str(error))
        for name in self.containers:
            try:
                (self.out / (name + ".container.log")).write_text(self.docker("logs", name))
            except (RuntimeError, subprocess.TimeoutExpired) as error:
                self.report.setdefault("cleanup_errors", []).append(str(error))
        for name in reversed(self.containers):
            try:
                self.docker("rm", "-f", name)
            except (RuntimeError, subprocess.TimeoutExpired) as error:
                self.report.setdefault("cleanup_errors", []).append(str(error))
        if self.network:
            try:
                self.docker("network", "rm", self.network)
            except (RuntimeError, subprocess.TimeoutExpired) as error:
                self.report.setdefault("cleanup_errors", []).append(str(error))
        # #36: teardown can trigger a command failure after the last client sample.
        # Read the bind-mounted journals only after stopping every owned container.
        journal_errors = self.audit_final_journals()
        if journal_errors:
            self.report["journal_errors"] = journal_errors
        if self.report.get("cleanup_errors") or journal_errors:
            self.report["passed"] = False
        self.save()
        if "failure" not in self.report:
            if self.report.get("cleanup_errors"):
                raise RuntimeError("qualification cleanup failed; see summary.json")
            if journal_errors:
                raise RuntimeError("qualification final journal audit failed; see summary.json")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", required=True)
    parser.add_argument("--image", required=True)
    parser.add_argument("--source-id", required=True)
    parser.add_argument("--out", required=True)
    parser.add_argument("--full", action="store_true")
    parser.add_argument("--expiry", action="store_true",
                        help="qualify stopped/dead owners while supervisor cleanup is held")
    campaign = Campaign(parser.parse_args())

    def interrupted(signum, _frame):
        raise InterruptedError('qualification interrupted by signal ' + str(signum))

    signal.signal(signal.SIGTERM, interrupted)
    try:
        campaign.run()
    except BaseException as error:
        campaign.report["failure"] = str(error)
        raise
    finally:
        campaign.cleanup()


if __name__ == "__main__":
    main()
