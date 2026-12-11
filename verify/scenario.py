"""Public multicontainer smoke. Each writer owns its connection and generator."""
import http.client
import json
import os
import random
import sys
import time
from urllib.parse import urlencode, urlparse


class Client:
    def __init__(self, name):
        location = urlparse(os.environ["KEYRAFT_URL"])
        self.conn = http.client.HTTPConnection(location.hostname, location.port, timeout=12)
        self.headers = {"Authorization": "Bearer " + os.environ["KEYRAFT_OPERATOR_TOKEN"],
                        "User-Agent": name, "Content-Type": "application/json"}

    def call(self, method, target, value=None, expected=(200, 201, 204)):
        self.conn.request(method, target, json.dumps(value) if value is not None else None, self.headers)
        reply = self.conn.getresponse()
        raw = reply.read()
        body = json.loads(raw) if raw else None
        if reply.status not in expected:
            raise RuntimeError(f"{method} {target}: {reply.status} {body}")
        return reply.status, body

    def get(self, target, **query):
        if query:
            target += "?" + urlencode(query)
        return self.call("GET", target)[1]

    def post(self, target, value=None):
        return self.call("POST", target, value)[1]


def until(fn, seconds=45):
    end = time.monotonic() + seconds
    while time.monotonic() < end:
        result = fn()
        if result is not None and result is not False:
            return result
        time.sleep(0.035)
    raise AssertionError("condition did not become true: " + fn.__name__)


def write(api, client, request, changes):
    return api.post("/v1/records", {"client": client, "request": request, "changes": changes})


def writer(name, seed):
    api = Client(name)
    gen = random.Random(seed)
    n = 0
    last_route = 0
    while True:
        private = gen.choice(range(103, 110) if name == "client-a" else range(111, 118))
        edits = [{"key": 110, "value": f"{name}:{n}:{gen.randrange(65536)}"},
                 {"key": private, "value": str(n)}]
        if n % 11 == 4:
            edits[0] = {"key": 110, "delete": True}
        receipt = write(api, name, f"round-{n}", edits)
        assert receipt["versions"][0]["key"] == 110
        assert receipt["first"] + 1 == receipt["last"]
        route = receipt["route_revision"]
        if route != last_route:
            print(f"{name} route {route} committed {receipt['first']}", flush=True)
            last_route = route
        n += 1
        time.sleep(gen.uniform(.20, .31))


def reader():
    api = Client("continuous-reader")
    high = 0
    count = 0
    while True:
        page = api.get("/v1/records", start=97, end=124, limit=100)
        keys = [row["key"] for row in page["rows"]]
        assert keys == sorted(set(keys)), keys
        assert all(97 <= key < 124 for key in keys), keys
        assert all(row["sequence"] <= page["view"]["as_of"] for row in page["rows"])
        revision = page["view"]["route_revision"]
        if revision > high:
            print(f"reader route {revision} at {page['view']['as_of']}", flush=True)
            high = revision
        count += 1
        time.sleep(.07)


def backlog():
    api = Client("backlog")
    box = until(lambda: (current if (current := api.get("/v1/admin/broker"))["waiting"] >= 2 else None))
    assert box["consumers"] == 0 and box["quarantine"] == 0, box
    print("physical broker backlog", box)


def status(api):
    return api.get("/v1/admin/state")


def move(api, start, end, site):
    route = status(api)["route"]["revision"]
    return api.post("/v1/admin/moves", {"span": {"start": start, "end": end},
                    "destination": site, "expected_route": route})


def action(api, plan, verb, limit=3):
    return api.post(f"/v1/admin/moves/{plan['id']}/{verb}?limit={limit}")


def retry_action(api, plan, verb):
    path = f"/v1/admin/moves/{plan['id']}/{verb}"
    def step():
        code, result = api.call("POST", path, expected=(200, 503))
        if code == 200:
            return result
        assert result["error"]["code"] == "sequence_pending", result
        return None
    return until(step)


def copy_check(api, plan):
    for phase, done in (("copy", "copied"), ("verify", "verified")):
        for _ in range(100):
            code, result = api.call("POST", f"/v1/admin/moves/{plan['id']}/{phase}?limit=3",
                                    expected=(200, 503))
            if code == 503:
                assert result["error"]["code"] == "sequence_pending", result
                time.sleep(.12)
                continue
            result = result.get("move", result)
            if result["phase"] == done:
                break
        else:
            raise AssertionError(f"{phase} did not complete")
    assert result["copied_rows"] == result["checked_rows"], result
    return result


def view(api, start, end, minimum=0):
    data = {"span": {"start": start, "end": end}, "ttl_seconds": 100, "minimum_sequence": minimum}
    def step():
        code, result = api.call("POST", "/v1/views", data, expected=(201, 503))
        if code == 201:
            return result
        assert result["error"]["code"] == "sequence_pending", result
        return None
    return until(step)


def page_all(api, lease, limit=3):
    after = -1
    combined = []
    while True:
        page = api.get("/v1/views/" + lease["view"], after=after, limit=limit)
        assert page["view"]["as_of"] == lease["as_of"]
        assert page["view"]["parts"] == lease["parts"]
        for row in page["rows"]:
            assert row["key"] > after
            after = row["key"]
            combined.append(row)
        if page["after"] is None:
            return combined
        assert page["after"] == after


def audited(api, lease):
    after = -1
    while True:
        page = api.get("/v1/admin/views/" + lease["view"] + "/audit", after=after, limit=4)
        assert page["differences"] == [], page
        if page["after"] is None:
            break
        assert page["after"] > after
        after = page["after"]


def release(api, lease):
    api.call("DELETE", "/v1/views/" + lease["view"])


def cleanup(api, plan):
    for _ in range(100):
        code, result = api.call("POST", f"/v1/admin/moves/{plan['id']}/cleanup?limit=3",
                                expected=(200, 503))
        if code == 503:
            assert result["error"]["code"] == "sequence_pending", result
            time.sleep(.05)
            continue
        assert result["pinned_views"] == 0, result
        if result["move"]["cleaned"]:
            return result["move"]
    raise AssertionError("cleanup did not complete")


def writers_during(api, after, phase):
    def both():
        history = api.get("/v1/records/110/history", limit=60)["items"]
        names = {row["value"].split(":", 1)[0] for row in history
                 if row["sequence"] > after and not row.get("deleted")}
        return {"client-a", "client-b"}.issubset(names)
    until(both, 12)
    print("both independent writers advanced", phase, after)


def moves():
    api = Client("controller")
    setup = [{"key": key, "value": f"seed:{key}"} for key in (99, 100, 101, 120, 121, 122)]
    baseline = write(api, "controller", "seed", setup)
    old = view(api, 99, 123)
    expected = page_all(api, old)
    # A failed batch must roll back even its materialized first write and outbox position.
    code, failure = api.call("POST", "/v1/records", {
        "client": "controller", "request": "bad-batch",
        "changes": [{"key": 100, "value": "did not commit"}, {"key": 120, "if_revision": 0, "delete": True}]
    }, expected=(409,))
    assert failure["error"]["code"] == "revision_conflict"
    assert api.get("/v1/records/100")["row"] == baseline["versions"][1]
    plan = move(api, 100, 120, "b")
    writers_during(api, plan["fence"], "copying")
    delete = write(api, "controller", "during-move", [{"key": 101, "delete": True}])
    mid = copy_check(api, plan)
    switched = retry_action(api, plan, "cutover")
    assert switched["phase"] == "cutover"
    after = view(api, 99, 123, delete["last"])
    assert [part["owner"]["site"] for part in after["parts"]] == ["a", "b", "a"]
    assert 101 not in [row["key"] for row in page_all(api, after)]
    audited(api, after)
    assert page_all(api, old) == expected
    writers_during(api, after["as_of"], "first cutover")
    reverted = retry_action(api, plan, "revert")
    assert reverted["phase"] == "reverted"
    writers_during(api, reverted["retire_fence"], "rolled back")
    assert action(api, plan, "cleanup")["pinned_views"] >= 1
    release(api, after)
    assert cleanup(api, plan)["placement_dropped"]
    print("copy and revert", plan["id"], mid["checked_rows"])
    second = move(api, 100, 120, "b")
    writers_during(api, second["fence"], "retry copying")
    copy_check(api, second)
    retry_action(api, second, "cutover")
    writers_during(api, status(api)["committed"], "second cutover")
    action(api, second, "finish")
    assert action(api, second, "cleanup")["pinned_views"] >= 1
    assert page_all(api, old) == expected
    release(api, old)
    retired = cleanup(api, second)
    assert retired["removed_rows"] > 0
    third = move(api, 108, 114, "a")
    writers_during(api, third["fence"], "return copying")
    copy_check(api, third)
    retry_action(api, third, "cutover")
    writers_during(api, status(api)["committed"], "return cutover")
    action(api, third, "finish")
    assert cleanup(api, third)["removed_rows"] > 0
    print("finished rebalance", second["id"], third["id"])


def fallback():
    api = Client("fallback")
    plan = move(api, 130, 140, "b")
    copy_check(api, plan)
    retry_action(api, plan, "cutover")
    probes = iter(range(100000))

    def refused(tag):
        code, _ = api.call("POST", "/v1/records", {
            "client": "controller", "request": f"probe-{tag}-{next(probes)}",
            "changes": [{"key": 95, "value": tag}]}, expected=(200, 500))
        return code == 500

    print("FAULT inject", flush=True)
    until(lambda: refused("arm"))
    # The old home refuses writes; the new owner keeps accepting the range.
    batch = write(api, "controller", "fallback-batch", [
        {"key": 131, "value": "kept-1"},
        {"key": 132, "value": "gone"},
        {"key": 135, "value": "kept-2"}])
    update = write(api, "controller", "fallback-update", [{"key": 131, "value": "kept-1b"}])
    write(api, "controller", "fallback-delete", [{"key": 132, "delete": True}])
    # Accepted receipts stay readable.
    again = api.get("/v1/receipts/controller/fallback-batch")
    assert again["first"] == batch["first"] and again["last"] == batch["last"], again
    # Current reads still come from the target.
    def served():
        page = api.get("/v1/records", start=130, end=140, limit=20)
        rows = {row["key"]: row["value"] for row in page["rows"]}
        if rows.get(131) == "kept-1b" and rows.get(135) == "kept-2" and 132 not in rows:
            return page
    until(served)
    # Rollback is explicitly blocked while the old home is behind.
    def lagging():
        ready = api.get(f"/v1/admin/moves/{plan['id']}/readiness")
        if ready["mirror_pending"] > 0:
            return ready
    ready = until(lagging)
    revert = next(a for a in ready["actions"] if a["name"] == "revert")
    assert not revert["ready"] and revert["blockers"], ready
    code, denied = api.call("POST", f"/v1/admin/moves/{plan['id']}/revert", expected=(503,))
    assert denied["error"]["code"] == "sequence_pending", denied
    print("FAULT heal", flush=True)
    until(lambda: not refused("healed"))
    # The original range is backfilled in accepted order, then rollback opens.
    def caught_up():
        ready = api.get(f"/v1/admin/moves/{plan['id']}/readiness")
        return ready["mirror_pending"] == 0 and ready
    until(caught_up)
    reverted = retry_action(api, plan, "revert")
    assert reverted["phase"] == "reverted", reverted
    # The same batch is fully visible back on the original home.
    def back():
        page = api.get("/v1/records", start=130, end=140, limit=20)
        rows = {row["key"]: row["value"] for row in page["rows"]}
        if rows.get(131) == "kept-1b" and rows.get(135) == "kept-2" and 132 not in rows:
            return page
    page = until(back)
    assert [part["owner"]["site"] for part in page["view"]["parts"]] == ["a"], page
    snap = view(api, 130, 140, update["last"])
    audited(api, snap)
    release(api, snap)
    done = cleanup(api, plan)
    assert done["placement_dropped"], done
    print("fallback window", plan["id"], batch["first"], batch["last"], flush=True)


def final():
    api = Client("final")
    last = status(api)["committed"]
    snap = view(api, 99, 123, last)
    assert [p["owner"]["site"] for p in snap["parts"]] == ["a", "b", "a", "b", "a"]
    rows = page_all(api, snap)
    audited(api, snap)
    release(api, snap)
    assert {100, 120, 121}.issubset({row["key"] for row in rows})
    assert 101 not in {row["key"] for row in rows}
    history = api.get("/v1/records/110/history", limit=500)["items"]
    assert len(history) >= 8
    present = {r["value"].split(":", 1)[0] for r in history if not r.get("deleted")}
    assert present == {"client-a", "client-b"}, present
    assert len({r["sequence"] for r in history}) == len(history)
    queue = api.get("/v1/admin/broker")
    assert queue["consumers"] == 1 and queue["quarantine"] == 0, queue
    print("final", {"cut_routes": len(snap["parts"]), "visible": len(rows), "sequence": last,
                    "same_key_revisions": len(history), "queue": queue})


if __name__ == "__main__":
    cmd = sys.argv[1]
    if cmd == "writer":
        writer(sys.argv[2], int(sys.argv[3]))
    else:
        {"reader": reader, "backlog": backlog, "moves": moves, "fallback": fallback, "final": final}[cmd]()
