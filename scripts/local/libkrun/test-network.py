"""Real VM/CLI regression. Run from checkout root; Internet probes require --online."""
import argparse
import json
import os
from pathlib import Path
import signal
import socket
import subprocess
import tempfile
import time


DNS = r"""
import socket, struct, sys
def read_exact(sock, n):
    out = b""
    while len(out) < n:
        part = sock.recv(n - len(out))
        assert part, "early DNS/TCP EOF"
        out += part
    return out
q = bytes.fromhex("4a9b01000001000000000000076578616d706c6503636f6d0000010001")
for proto in (socket.SOCK_DGRAM, socket.SOCK_STREAM):
    with socket.socket(socket.AF_INET, proto) as s:
        s.settimeout(6)
        s.connect(("1.1.1.1", 53))
        if proto == socket.SOCK_DGRAM:
            s.send(q)
            response = s.recv(1500)
        else:
            s.sendall(struct.pack("!H", len(q)) + q)
            response = read_exact(s, struct.unpack("!H", read_exact(s, 2))[0])
        assert response[:2] == q[:2] and response[2] & 128
        assert response[3] & 15 == int(sys.argv[1]), response.hex()
        if sys.argv[1] == "0": assert int.from_bytes(response[6:8], "big") > 0
"""
HTTPS = r"""
import socket, ssl, sys
with socket.create_connection((sys.argv[1], 443), 4) as raw:
    with ssl.create_default_context().wrap_socket(raw, server_hostname="example.com") as s:
        s.sendall(b"HEAD / HTTP/1.1\r\nHost: example.com\r\nConnection: close\r\n\r\n")
        assert s.makefile("rb").readline().split()[1] == b"200"
"""
DENIED = r"""
import socket, sys
try:
    with socket.create_connection((sys.argv[1], int(sys.argv[2])), 1): pass
except OSError: pass
else: raise AssertionError("unexpected TCP admission")
"""
DOMAIN_HTTPS = r"""
import http.client, socket, ssl, sys
allowed, denied = sys.argv[1:]
with socket.create_connection((allowed, 443), 6) as raw:
    with ssl.create_default_context().wrap_socket(raw, server_hostname=allowed) as tls:
        tls.sendall(f"HEAD / HTTP/1.1\r\nHost: {allowed}\r\nConnection: close\r\n\r\n".encode())
        status = tls.makefile("rb").readline().decode().strip()
        assert status.split()[1] == "200", status
http_conn = http.client.HTTPConnection(allowed, timeout=6)
try:
    http_conn.request("HEAD", "/")
    http_status = http_conn.getresponse().status
    assert 200 <= http_status < 400, (allowed, http_status)
finally: http_conn.close()
try: socket.getaddrinfo(denied, 443, socket.AF_INET)
except socket.gaierror: pass
else: raise AssertionError(f"unexpected DNS admission for {denied}")
print(f"{allowed}: TLS {status}, plaintext HTTP {http_status}; {denied}: DNS lookup blocked", flush=True)
"""
NTP = r"""
import os, socket, sys
with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as s:
    s.settimeout(3)
    s.connect((sys.argv[1], 123))
    stamp = os.urandom(8)
    s.send(b"\x23" + bytes(39) + stamp)
    reply = s.recv(512)
    assert len(reply) >= 48 and reply[0] & 7 == 4 and reply[24:32] == stamp
"""

PROBE = r"""
import os, socket, time
# One long-running managed command. An AAAA query to an admitted resolver is
# answered locally: REFUSED under the pinned deny policy, NODATA under allow.
q = bytes.fromhex("4a9b01000001000000000000076578616d706c6503636f6d00001c0001")
with open("/workspace/net-history","w",buffering=1) as log:
    while True:
        with socket.socket(socket.AF_INET,socket.SOCK_DGRAM) as s:
            s.settimeout(.25)
            try:
                s.connect(("1.1.1.1",53))
                s.send(q)
                status = str(s.recv(512)[3] & 15)
            except OSError:
                status = "down"
            print(os.getpid(), status, file=log)
        time.sleep(.1)
"""

def until(check, seconds=5):
    deadline=time.monotonic()+seconds
    while True:
        result=check()
        if result: return result
        if time.monotonic()>=deadline: raise AssertionError("condition not reached before deadline")
        time.sleep(.05)

def live(pid):
    try: os.kill(pid,0)
    except ProcessLookupError: return False
    return True

def parent(pid):
    return int(subprocess.check_output(["ps","-o","ppid=","-p",str(pid)],text=True))


def smoke(root, bundle, online):
    # Hold a replacement unavailable without changing the caller's bundle.
    source_bundle = bundle
    bundle = root / "libkrun"
    subprocess.run(["/bin/cp", "-cR", source_bundle, bundle], check=True)
    binaries = Path(os.environ.get("CARGO_TARGET_DIR", "target")) / "debug"
    # Exercise this checkout's gateway without modifying the supplied bundle.
    subprocess.run(["/bin/cp", binaries / "space-netgtw-svc", bundle / "space-netgtw-svc"],check=True)
    (bundle / "guest-nic-dgram-v1").touch()
    sock = root / "api.sock"
    env = dict(os.environ, SPACE_LOCAL_SOCKET=str(sock))
    policy = root / "policy.json"
    def cli(*args, check=True):
        result = subprocess.run([binaries / "space-local", *args], env=env,
                                text=True, capture_output=True, timeout=45)
        if check and result.returncode:
            raise RuntimeError(f"{args[0]}: {result.stdout} {result.stderr}")
        return result

    def start_controller():
        args = [binaries / "space-local-svc", "--socket", sock, "--controller-grace","10s"]
        proc = subprocess.Popen(args, stdout=subprocess.DEVNULL)
        for _ in range(100):
            if proc.poll() is not None:
                raise RuntimeError("controller exited")
            if sock.exists() and cli("runtimes", check=False).returncode == 0:
                return proc
            time.sleep(.1)
        proc.kill()
        proc.wait()
        raise RuntimeError("controller not ready")

    def stop_controller(proc):
        proc.send_signal(signal.SIGTERM)
        proc.wait(timeout=12)

    def configure(default, allow):
        policy.write_text(json.dumps({"version": "v1", "egress": {
            "default_action": default, "allow": [{"ip": ip} for ip in allow]}}))
        cli("network-policy","--template","linux:local","--file",policy)

    def applied(sandbox,source):
        def observed():
            v=dict(l.split(": ",1) for l in cli("network-policy",sandbox).stdout.splitlines())
            return v["source"]==source and v["applied revision"]==v["desired revision"]
        until(observed,10)

    def guest(script, *args):
        return cli("exec", vm, "--", "python3", "-c", script, *args).stdout.strip()

    def child(pid):
        result = subprocess.run(["pgrep", "-P", str(pid), "-x", "space-netgtw-svc"],
                                text=True, capture_output=True)
        return result.stdout.strip()

    ips = ["1.1.1.1"]
    if online:
        https = socket.gethostbyname("example.com")
        ntp = socket.gethostbyname("time.cloudflare.com")
        ips.extend([https, ntp])
    controller = start_controller()
    vm = None
    other = None
    try:
        vm = cli("create", "--template", "linux:local","--autostart").stdout.strip()
        def vm_pid():
            row, = [r for r in cli("list").stdout.splitlines() if vm in r]
            return int(row.split()[-1])
        def expect_health(aggregate, gateway_status, gateway_pid):
            def observed():
                rows = [line.split() for line in cli("list").stdout.splitlines() if vm in line]
                if rows != [[vm, "libkrun", "running", aggregate, str(pid)]]:
                    return False
                expected = [
                    ["worker", "running", str(worker)],
                    ["libkrun", "running", str(pid)],
                    ["net-gateway", *gateway_status.split(), str(gateway_pid)],
                ]
                for command in ("health", "get"):
                    lines = [line.split() for line in cli(command, vm).stdout.splitlines()]
                    if ["health:", aggregate] not in lines or not all(row in lines for row in expected):
                        return False
                return True
            until(observed)
        pid = vm_pid()
        worker = parent(pid)
        gateway = int(child(worker))
        expect_health("healthy", "ready", gateway)
        applied(vm,"template")
        assert '"default_action":"deny"' in cli("network-policy",vm).stdout
        # Local AAAA replies do not depend on Internet DNS. Closed drops the
        # packet; open admits the resolver and returns NODATA.
        query=r'''
import socket, sys, time
name = sys.argv[1] if len(sys.argv) > 1 else "example.com"
qname = b"".join(bytes([len(s)]) + s.encode("ascii") for s in name.split("."))
q = bytes.fromhex("4a9b01000001000000000000") + qname + bytes.fromhex("00001c0001")
with socket.socket(socket.AF_INET,socket.SOCK_DGRAM) as s:
    s.settimeout(.6)
    s.sendto(q,("1.1.1.1",53))
    try: print(s.recv(512)[3]&15)
    except socket.timeout: print("down")
'''
        other=cli("create","--template","linux:local","--autostart","--network-policy","open").stdout.strip()
        def sample(sbx, name="example.com"):
            return cli("exec",sbx,"--","python3","-c",query,name).stdout.strip()
        applied(other,"own")
        assert (sample(vm),sample(other))==("down","0")
        configure("allow",[])
        applied(vm,"template")
        assert sample(vm)=="0"
        # An established stream to the reserved resolver must lose admission
        # when the template tightens, even if the guest command remains live.
        hold=query.split("with socket.socket")[0]+'''
import struct
from pathlib import Path
with socket.create_connection(("1.1.1.1",53),3) as s:
    s.settimeout(1)
    def check():
        s.sendall(struct.pack("!H",len(q))+q)
        def exact(count):
            result=b""
            while len(result)<count:
                chunk=s.recv(count-len(result))
                assert chunk, "TCP stream closed"
                result+=chunk
            return result
        answer=exact(struct.unpack("!H",exact(2))[0])
        assert answer[:2]==q[:2] and answer[3]&15==0
    check()
    Path("/workspace/flow-open").touch()
    while not Path("/workspace/flow-check").exists(): time.sleep(.05)
    try: check()
    except (OSError, AssertionError): pass
    else: raise AssertionError("old TCP stream survived tightening")
'''
        with subprocess.Popen([binaries/"space-local","exec",vm,"--","python3","-c",hold],env=env) as stream:
            try:
                until(lambda: guest("import os;print(os.path.isfile('/workspace/flow-open'))")=="True")
                cli("network-policy","--template","linux:local","--set","close")
                applied(vm,"template")
                guest("from pathlib import Path;Path('/workspace/flow-check').touch()")
                assert stream.wait(timeout=5)==0
            finally:
                if stream.poll() is None: stream.kill()
        assert (sample(vm),sample(other))==("down","0")
        cli("network-policy",other,"--clear")
        applied(other,"template")
        assert sample(other)=="down"
        configure("deny",ips)
        applied(vm,"template")
        applied(other,"template")
        assert (sample(vm),sample(other))==("5","5") and vm_pid()==pid
        # The guest uses one live override, independent of the other VM.
        for allowed, denied in [("example.com","example.org"), ("example.org","example.com")]:
            policy.write_text(json.dumps({"version":"v1","egress":{
                "default_action":"deny",
                "allow":[{"ip":"1.1.1.1"},{"ip":"8.8.8.8"},{"domain":allowed},
                         {"wildcard_domain":"*.allowed.test"}],
                "deny":[{"domain":"private.allowed.test"}]}}))
            cli("network-policy",vm,"--file",policy)
            applied(vm,"own")
            for name, expected in [(allowed,"0"),(denied,"5"),("www.allowed.test","0"),
                                   ("allowed.test","5"),("private.allowed.test","5")]:
                assert sample(vm,name)==expected,name
            if online: print(guest(DOMAIN_HTTPS,allowed,denied),flush=True)
        cli("network-policy",vm,"--clear")
        applied(vm,"template")
        assert vm_pid()==pid and (sample(vm),sample(other))==("5","5")
        print("PASS: exact and wildcard domains, explicit deny precedence, live switch and clear")
        cli("delete",other)
        other=None
        gateway=int(child(worker))
        print("PASS: two live VMs, inherited deny-all, atomic create override, clear, template propagation and established-flow revocation")
        guest(DNS, "5")  # REFUSED for an unattributed domain, no external lookup
        if online:
            guest(HTTPS, https)
            guest(NTP, ntp)
        stop_controller(controller)
        controller = start_controller()
        assert (vm_pid(), int(child(worker))) == (pid, gateway)
        guest(DNS, "5")
        assert parent(gateway)==worker
        gateway_bin = bundle / "space-netgtw-svc"
        held = bundle / "gateway-held"
        gateway_bin.rename(held)
        os.kill(gateway,signal.SIGKILL)
        expect_health("degraded", "restarting", "-")
        stop_controller(controller)
        controller = start_controller()
        expect_health("degraded", "restarting", "-")
        pending=cli("network-policy",vm,"--set","close").stdout
        assert "source: own" in pending and "applied revision: unconfirmed" in pending
        held.rename(gateway_bin)
        until(lambda: child(worker) not in ("", str(gateway)))
        assert vm_pid()==pid
        expect_health("healthy", "ready", int(child(worker)))
        applied(vm,"own")
        assert sample(vm)=="down"
        cli("network-policy",vm,"--clear")
        applied(vm,"template")
        print("PASS: gateway recovery uses a policy changed during the outage; controller reattach preserves the VM")
        guest(DNS,"5")
        if online:
            guest(HTTPS, https)
            guest(NTP, ntp)
        # Observe a second crash from inside the guest with NO controller
        # present. The probe writes its history to the retained instance disk.
        probe=subprocess.Popen([binaries/"space-local","exec",vm,"--","python3","-c",PROBE],
                               env=env,stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL)
        try:
            until(lambda: guest("from pathlib import Path; p=Path('/workspace/net-history');print(p.read_text() if p.exists() else '')"))
            old=int(child(worker))
            lost=time.monotonic()
            controller.kill()
            controller.wait(timeout=3)
            assert parent(old)==worker
            os.kill(old,signal.SIGSTOP)  # deterministic outage before the crash
            time.sleep(4.5)
            os.kill(old,signal.SIGKILL)
            replacement=int(until(lambda: (p:=child(worker)) and p!=str(old) and p))
            assert live(pid)
            # The original 10s deadline, not 10s after the replacement.
            until(lambda: not any(live(p) for p in (pid,worker,replacement)),max(.1,lost+13-time.monotonic()))
            elapsed=time.monotonic()-lost
            assert 9.7 <= elapsed <= 13, elapsed
        finally:
            if probe.poll() is None: probe.terminate()
            probe.wait(timeout=4)
        controller=start_controller()
        until(lambda: "stopped" in cli("list").stdout)
        configure("deny",ips)
        cli("start",vm)
        history=guest("print(open('/workspace/net-history').read())").splitlines()
        pids,outcomes=zip(*(r.split() for r in history))
        assert len(set(pids))==1 and set(outcomes)=={"5","down"}, history
        assert outcomes[0]=="5" and "5" in outcomes[outcomes.index("down")+1:],history
        cli("stop",vm)
        print(f"PASS: same guest command before/during/after gateway crash; pair expired {elapsed:.2f}s after controller loss")
        if online:
            configure("allow", [])
            cli("start", vm)
            guest(DNS, "0")  # positive A answers over both reserved-DNS transports
            cli("stop", vm)
            configure("deny", [])
            cli("start", vm)
            guest(DENIED, https, "443")  # same address that returned HTTP 200 earlier
            cli("stop", vm)
        # Neither an unexpected VM loss nor the worker's own death should
        # leave an orphan gateway, reboot the VM, or issue a clean stop receipt.
        for victim in ("vm","worker"):
            cli("start",vm)
            pid=vm_pid()
            worker=parent(pid)
            gateway=int(child(worker))
            assert parent(gateway)==worker and parent(pid)==worker
            os.kill(pid if victim=="vm" else worker,signal.SIGKILL)
            until(lambda: not any(live(p) for p in (pid,worker,gateway)),12)
            stop_controller(controller)
            controller=start_controller()
            until(lambda:"failed" in cli("list").stdout)
            print(f"PASS: {victim} death left no VM or gateway and reconciled as failed")
        policy.write_text('{"version":"v1","egress":{"default_action":"allow"},"tls_interception":"on"}')
        assert cli("network-policy",vm,"--file",policy,check=False).returncode != 0, "unsupported policy admitted"
        cli("delete", vm)
        vm = None
        print("PASS: libkrun packet gateway, controller reattach, fail-closed lifecycle and policy validation"
              + ("; HTTPS, UDP/NTP and DNS A" if online else ""))
    finally:
        if other and controller.poll() is None:
            cli("delete", other, check=False)
        if vm and controller.poll() is None:
            cli("delete", vm, check=False)
        if controller.poll() is None:
            stop_controller(controller)
        # Do not leave a launchd job running if a check failed during controller restart.
        for plist in (root / "jobs").glob("*.plist"):
            subprocess.run(["launchctl","bootout",f"gui/{os.getuid()}",plist], check=False)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("bundle", type=Path)
    parser.add_argument("--online", action="store_true")
    args = parser.parse_args()
    with tempfile.TemporaryDirectory(prefix="sgw-", dir="/tmp") as root:
        smoke(Path(root), args.bundle.resolve(strict=True), args.online)
