"""Create (or reuse) the UC SERVICE credential for the sync stack's role; write e2e/out/svc_cred.json."""
import json, os, sys
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "run"))
from lib import api, ENVJ, OUT, PREFIX
name = f"{PREFIX.replace('-', '_')}_glue_sqs"
r = api("GET", f"/api/2.1/unity-catalog/credentials/{name}")
if r.get("_http_error") == 404:
    r = api("POST", "/api/2.1/unity-catalog/credentials", {"name": name, "purpose": "SERVICE", "skip_validation": True,
          "aws_iam_role": {"role_arn": ENVJ["uc_service_credential_role_arn"]},
          "comment": "Glue + SQS access for the UC<->Glue sync jobs"})
if "_http_error" in r:
    sys.exit(f"credential error: {r}")
ext = r["aws_iam_role"]["external_id"]
json.dump({"name": name, "external_id": ext, "role_arn": r["aws_iam_role"]["role_arn"]}, open(os.path.join(OUT, "svc_cred.json"), "w"), indent=1)
print("service credential", name, "external_id", ext)
