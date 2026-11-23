"""E2E helpers: Databricks (as the test SP) + AWS clients. Everything comes from e2e/out/env.json (configure.py)."""
import json, os, time, urllib.parse, urllib.request, urllib.error, base64
import boto3

E2E = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
OUT = os.path.join(E2E, "out")
ENVJ = json.load(open(os.path.join(OUT, "env.json")))
INP = ENVJ["inputs"]
SECRET = {}
for line in open(os.path.join(OUT, "sp.env")):
    k, v = line.strip().removeprefix("export ").split("=", 1); SECRET[k] = json.loads(v)
HOST, CID, CSEC = ENVJ["host"].rstrip("/"), ENVJ["sp_client_id"], SECRET["SP_SECRET"]
WSID = ENVJ["workspace_id"]
TF = ENVJ                      # cluster_id, warehouse_id, queue urls, lambda/log-group names ...
REGION = INP["aws_region"]
PREFIX = INP["name_prefix"]
S = boto3.Session(profile_name=INP["aws_profile"], region_name=REGION)
glue, sqs, logs, s3, lam = (S.client(x) for x in ("glue", "sqs", "logs", "s3", "lambda"))
_tok = {"t": None, "exp": 0}


def token():
    if time.time() > _tok["exp"] - 120:
        body = urllib.parse.urlencode({"grant_type": "client_credentials", "scope": "all-apis"}).encode()
        req = urllib.request.Request(f"{HOST}/oidc/v1/token", data=body, method="POST")
        req.add_header("Authorization", "Basic " + base64.b64encode(f"{CID}:{CSEC}".encode()).decode())
        d = json.loads(urllib.request.urlopen(req, timeout=30).read())
        _tok.update(t=d["access_token"], exp=time.time() + d["expires_in"])
    return _tok["t"]


def api(method, path, body=None):
    req = urllib.request.Request(HOST + path, data=json.dumps(body).encode() if body is not None else None, method=method,
                                 headers={"Authorization": "Bearer " + token(), "Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=300) as r:
            t = r.read().decode(); return json.loads(t) if t else {}
    except urllib.error.HTTPError as e:
        return {"_http_error": e.code, "_body": e.read().decode()[:3000]}


def sql(stmt, wh=None, raise_on_error=True):
    wh = wh or TF["warehouse_id"]
    r = api("POST", "/api/2.0/sql/statements", {"warehouse_id": wh, "statement": stmt, "wait_timeout": "50s", "on_wait_timeout": "CONTINUE"})
    while r.get("status", {}).get("state") in ("PENDING", "RUNNING"):
        time.sleep(2); r = api("GET", f"/api/2.0/sql/statements/{r['statement_id']}")
    st = r.get("status", {})
    if st.get("state") != "SUCCEEDED":
        msg = (st.get("error") or {}).get("message") or r
        if raise_on_error:
            raise RuntimeError(f"SQL failed: {stmt[:200]} -> {str(msg)[:800]}")
        return {"error": str(msg)[:800]}
    return r.get("result", {}).get("data_array", []) or []


def cluster_state():
    return api("GET", f"/api/2.0/clusters/get?cluster_id={TF['cluster_id']}").get("state")


def ensure_cluster():
    if cluster_state() not in ("RUNNING", "PENDING", "RESIZING", "RESTARTING"):
        api("POST", "/api/2.0/clusters/start", {"cluster_id": TF["cluster_id"]})
    while cluster_state() != "RUNNING":
        time.sleep(15)


_ctx = {}
def py(code, timeout=1800, retries=2):
    """Run Python on the Glue-backed cluster. Retries UNAUTHORIZED_ACCESS once: right after the sync creates a UC
    schema rooted at a Glue database folder, Unity Catalog can briefly refuse path writes there."""
    for attempt in range(retries):
        try:
            return _py(code, timeout)
        except RuntimeError as e:
            if "UNAUTHORIZED_ACCESS" not in str(e) or attempt == retries - 1:
                raise
            time.sleep(30)


def _py(code, timeout=1800):
    """Run Python on the Glue-backed cluster (hive_metastore = Glue)."""
    ensure_cluster()
    cl = TF["cluster_id"]
    if "id" not in _ctx:
        _ctx["id"] = api("POST", "/api/1.2/contexts/create", {"clusterId": cl, "language": "python"})["id"]
    cmd = api("POST", "/api/1.2/commands/execute", {"clusterId": cl, "contextId": _ctx["id"], "language": "python", "command": code})["id"]
    t0 = time.time()
    while True:
        s = api("GET", f"/api/1.2/commands/status?clusterId={cl}&contextId={_ctx['id']}&commandId={cmd}")
        if s.get("status") in ("Finished", "Error", "Cancelled"):
            break
        if time.time() - t0 > timeout:
            raise TimeoutError(code[:100])
        time.sleep(2)
    r = s.get("results") or {}
    if r.get("resultType") == "error":
        raise RuntimeError((r.get("summary") or "") + "\n" + (r.get("cause") or "")[-3000:])
    return r.get("data")


def uc_table(fqn):
    return api("GET", f"/api/2.1/unity-catalog/tables/{urllib.parse.quote(fqn, safe='')}")


def wait_for(fn, timeout=900, every=10, desc=""):
    t0 = time.time()
    while time.time() - t0 < timeout:
        v = fn()
        if v:
            return v, round(time.time() - t0, 1)
        time.sleep(every)
    return None, round(time.time() - t0, 1)


def lambda_logs(fn_suffix, since_ms, pattern=""):
    name = ENVJ["log_group_names"][fn_suffix] if fn_suffix in ENVJ.get("log_group_names", {}) else f"/aws/lambda/{PREFIX}-{fn_suffix}"
    out, kw = [], {"logGroupName": name, "startTime": since_ms, "filterPattern": pattern}
    while True:
        r = logs.filter_log_events(**kw)
        out += [e["message"].rstrip() for e in r.get("events", [])]
        if not r.get("nextToken"):
            return out
        kw["nextToken"] = r["nextToken"]


def queue_depth(url):
    a = sqs.get_queue_attributes(QueueUrl=url, AttributeNames=["ApproximateNumberOfMessages", "ApproximateNumberOfMessagesNotVisible"])["Attributes"]
    return int(a["ApproximateNumberOfMessages"]), int(a["ApproximateNumberOfMessagesNotVisible"])
