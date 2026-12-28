"""Offline IAM evaluation of the role policies in infra/template.yaml (explicit deny > allow > implicit deny).
A simplification of AWS evaluation: identity policies only, no conditions."""
from fnmatch import fnmatchcase
from pathlib import Path
import yaml

class Loader(yaml.SafeLoader):
    pass

def tag(loader, suffix, node):
    if isinstance(node, yaml.ScalarNode):
        return loader.construct_scalar(node)
    return loader.construct_sequence(node) if isinstance(node, yaml.SequenceNode) else loader.construct_mapping(node)
Loader.add_multi_constructor("!", tag)

TEMPLATE = Path(__file__).resolve().parent.parent / "infra" / "template.yaml"
BUCKET = "arn:aws:s3:::lake"

def decide(role, action, resource):
    res = yaml.load(TEMPLATE.read_text(), Loader)["Resources"]
    allowed = False
    for policy in res[role]["Properties"]["Policies"]:
        for s in policy["PolicyDocument"]["Statement"]:
            as_list = lambda v: v if isinstance(v, list) else [v]
            patterns = [r.replace("${DataBucket.Arn}", BUCKET).replace("DataBucket.Arn", BUCKET) for r in as_list(s["Resource"])]
            if any(fnmatchcase(action, a) for a in as_list(s["Action"])) and any(fnmatchcase(resource, p) for p in patterns):
                if s["Effect"] == "Deny":
                    return "explicitDeny"
                allowed = True
    return "allowed" if allowed else "implicitDeny"
