"""Private export of the Midocean EUR print tariff. Never log supplier data."""
import json
import os
import sys
import re
from datetime import datetime
from decimal import Decimal
from zoneinfo import ZoneInfo

import requests

NAME = "print_pricelist_v2.json"
SOURCE = "https://api.midocean.com/gateway/printpricelist/2.0"
ROOT = "https://content.dropboxapi.com/2/files/"
SUPPORTED = {
    "NumberOfPositions": "B BP DI L1 L2 L3 L4 L5 L6 L7 PD1 PD2 PD3 PD4 PD5 PD6 PD7 RD1 RD2 RD3 TS1 TS2 TS3 TS4 TSM",
    "NumberOfColours": "P1 P2 P3 P4 P5 P6 P7 RS1 RS2 RS3 RS4 RS5 RS6 RS7 S1 S2 S3 S4 S5 S6 S7 TC",
    "AreaRange": "DL DO1 E RL TD1",
    "ColourAreaRange": "T1 TR",
}
EXPECTED = {code: mode for mode, codes in SUPPORTED.items() for code in codes.split()}


def require(ok):
    if not ok:
        raise ValueError("Invalid input")


def number(value):
    v = Decimal(str(value).replace(",", "."))
    require(v.is_finite() and v > 0)
    return v


def unique(entries, field):
    result = {v[field]: v for v in entries}
    require(len(entries) == len(result) and (all(result) or (field == "range_id" and list(result)==[""])))
    return result


def validate(data, today):
    require(data["currency"] == "EUR")
    start = datetime.fromisoformat(data["pricelist_valid_from"]).date()
    end = datetime.fromisoformat(data["pricelist_valid_until"]).date()
    require(start <= today <= end)
    handlers = unique(data["print_manipulations"], "code")
    require(set(handlers) == set("ABCDEZ"))
    for entry in handlers.values():
        number(entry["price"])
    techniques = unique(data["print_techniques"], "id")
    require(EXPECTED.keys() <= techniques.keys())
    signature = {}
    for code, mode in EXPECTED.items():
        t = techniques[code]
        require(t["pricing_type"] == mode)
        colors = "Colour" in mode
        require(t["next_colour_cost_indicator"] == str(colors).lower())
        number(t["setup"])
        bands = unique(t["var_costs"], "range_id")
        require(bands)
        for key, band in bands.items():
            quantities = []
            for row in band["scales"]:
                raw = str(row["minimum_quantity"])
                require(re.fullmatch(r"[1-9]\d*|[1-9]\d{0,2}(?:\.\d{3})+", raw))
                q = int(raw.replace(".", ""))
                require(q == int(q) and (q > quantities[-1] if quantities else q == 1))
                quantities.append(int(q))
                number(row["price"])
                if colors:
                    number(row["next_price"])
            require(quantities)
            signature[code, key] = quantities
    return start, signature


def body(obj):
    return json.dumps(obj, ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()


def request(method, url, **kwargs):
    response = requests.request(method, url, timeout=(15, 90), allow_redirects=False, **kwargs)
    if response.status_code != 200:
        raise RuntimeError(response.status_code)
    return response


def remote(path, auth):
    headers = dict(auth, **{"Dropbox-API-Arg":json.dumps({"path": path})})
    r = requests.post(ROOT+"download", headers=headers, timeout=(15,90), allow_redirects=False)
    if r.status_code == 409 and r.json().get("error_summary","").startswith("path/not_found"):
        return None, None
    if r.status_code != 200:
        raise RuntimeError(r.status_code)
    meta = json.loads(r.headers["Dropbox-API-Result"])
    require(meta["path_lower"] == path.lower() and meta["size"] == len(r.content))
    return r.content, meta["rev"]


def run():
    stage = "configuration"
    try:
        folder = os.environ["DROPBOX_BASE_PATH"].rstrip("/")
        require(folder.lower() in ("/midocean-export", "/hermes bruzzese/midocean-export"))
        path = folder + "/" + NAME
        stage = "official_print_pricelist"
        response = request("GET", SOURCE, headers={"Accept":"text/json",
            "x-Gateway-APIKey": os.environ["MIDOCEAN_API_KEY"]})
        require(0 < len(response.content) < 8000000)
        data = response.json()
        stage = "validate"
        start, signature = validate(data, datetime.now(ZoneInfo("Europe/Rome")).date())
        payload = body(data)
        stage = "dropbox_oauth"
        token = request("POST", "https://api.dropboxapi.com/oauth2/token",
            data={"grant_type":"refresh_token","refresh_token":os.environ["DROPBOX_REFRESH_TOKEN"]},
            auth=(os.environ["DROPBOX_APP_KEY"],os.environ["DROPBOX_APP_SECRET"])).json()["access_token"]
        auth = {"Authorization":"Bearer "+token}
        stage = "read_previous"
        old, rev = remote(path, auth)
        action = "unchanged"
        if old is not None:
            stage = "compare"
            before = json.loads(old)
            old_start, previous = validate(before, datetime.fromisoformat(before["pricelist_valid_from"]).date())
            require(start >= old_start and all(set(q) <= set(signature[k]) for k,q in previous.items()))
            require({t["id"] for t in before["print_techniques"]} <= {t["id"] for t in data["print_techniques"]})
        if old is None or body(before) != payload:
            stage = "conditional_upload"
            mode = {".tag":"update","update":rev} if rev else {".tag":"add"}
            opts = {"path":path,"mode":mode,"autorename":False,"strict_conflict":True}
            headers = dict(auth, **{"Content-Type":"application/octet-stream","Dropbox-API-Arg":json.dumps(opts)})
            request("POST",ROOT+"upload",headers=headers,data=payload)
            action = "updated" if rev else "created"
        stage = "verify"
        saved, _ = remote(path, auth)
        require(saved and body(json.loads(saved)) == payload)
        if action != "unchanged":
            require(saved == payload)
        print("PRINT_OK",action,start.isoformat(),len(data["print_techniques"]),len(EXPECTED),
              sum(map(len,signature.values())),len(data["print_manipulations"]))
    except Exception as exc:
        status = exc.args[0] if type(exc) is RuntimeError and exc.args and type(exc.args[0]) is int else 0
        print("PRINT_ERROR",stage,status)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(run())
