
import json
import subprocess
import sys
import time
import urllib.request

SIMULATOR = "http://localhost:9090"
TOXIPROXY = "http://localhost:8474"
PROMETHEUS = "http://localhost:9091"  # with --profile monitor (step 52): k6 pushes into it, and each action is a Grafana annotation
GRAFANA = "http://localhost:3000"
WARMUP_S = 30
K6_STARTUP_S = 1.5  # docker run until k6's first iteration; the events file records the real times anyway


def call(method, url, body=None):
    data = json.dumps(body).encode() if body is not None else None
    urllib.request.urlopen(urllib.request.Request(url, data, {"Content-Type": "application/json"}, method=method), timeout=5).read()


def reachable(url):
    try:
        urllib.request.urlopen(url, timeout=1).read()
        return True
    except OSError:
        return False


def annotate(label):
    try:  # a red line on every Grafana graph, tagged "chaos" (the dashboard shows that tag); no Grafana, no line
        call("POST", f"{GRAFANA}/api/annotations", {"time": int(time.time() * 1000), "tags": ["chaos"], "text": label})
    except OSError:
        pass


def docker(*args):
    return subprocess.run(["docker", *args], capture_output=True, text=True).stdout.strip()


def actions(action, target, value):
    """(do, undo) for one event."""
    
    proxy, condition = f"{TOXIPROXY}/proxies/{target}", f"{SIMULATOR}/sim/{target}/condition"
    
    toxic = lambda kind, attributes: lambda: call("POST", f"{proxy}/toxics", {"name": "chaos", "type": kind, "attributes": attributes})
    
    no_toxic = lambda: call("DELETE", f"{proxy}/toxics/chaos")
    
    container = lambda: docker("compose", "ps", "-aq", target)
    
    return {
        "slow": (lambda: call("PUT", condition, {"latencyFactor": float(value), "failureRate": 0}), lambda: call("DELETE", condition)),
        "fail": (lambda: call("PUT", condition, {"latencyFactor": 1, "failureRate": float(value)}), lambda: call("DELETE", condition)),
        "latency": (lambda: toxic("latency", {"latency": int(value)})(), no_toxic),  # lazy: the table is built for every action
        "hang": (toxic("timeout", {"timeout": 0}), no_toxic),  # timeout 0: data stops, the connection stays open forever
        "cut": (lambda: call("POST", proxy, {"enabled": False}), lambda: call("POST", proxy, {"enabled": True})),
        "kill": (lambda: docker("kill", container()), lambda: docker("start", container())),  # plain start: compose start would also start Kafka
    }[action]


def main(argv):
    
    options = dict(a.split("=", 1) for a in argv if "=" in a)
    
    name, *specs = [a for a in argv if "=" not in a]
    
    events, undos = [], []

    # Build a list of events to perform, each with a start time, label, and action to execute, based on the provided specifications. Each specification is parsed into a start time, duration, action, target, and optional value. The corresponding do and undo actions are generated for each event.
    for spec in specs:
        
        when, action, target, *value = spec.split()
        
        start, seconds = (float(x) for x in when.split("+"))
        
        do, undo = actions(action, target, value[0] if value else None)
        
        events += [(start, f"{action} {target} {' '.join(value)}".strip(), do), (start + seconds, f"end {action} {target}", undo)]
        
        undos.append(undo)

    k6 = subprocess.Popen(["docker", "compose", "--profile", "bench", "run", "--rm", "--no-deps", "k6", "run", "-q",
                           "-e", f"RATE={options.get('rate', 450)}", "-e", f"DURATION={options.get('duration', '120s')}",
                           "-e", f"SHAPE={options.get('shape', 'steady')}", "-e", f"WARMUP={WARMUP_S}s",
                           "-e", f"RETRY={options.get('retry', 'none')}",
                           "--out", f"json=/results/{name}.json.gz",
                           *(["--out", "experimental-prometheus-rw"] if reachable(f"{PROMETHEUS}/-/ready") else []),
                           "/scripts/charges.js"])
    
    measured_at = time.time() + K6_STARTUP_S + WARMUP_S
    log = []
    try:
        for at, label, act in sorted(events, key=lambda e: e[0]):
            time.sleep(max(0, measured_at + at - time.time()))
            if k6.poll() is not None:
                break
            act()
            log.append({"time": time.time(), "event": label})
            annotate(label)
            print(f"chaos {at:5.0f} s  {label}", flush=True)
        k6.wait()
    finally:
        for undo in undos:  # everything healthy again, even after an error or Ctrl-C (undoing twice is harmless)
            try:
                undo()
            except Exception:
                pass
        with open(f"target/k6/{name}.events", "w") as out:
            json.dump(log, out)


if __name__ == "__main__":
    main(sys.argv[1:])
