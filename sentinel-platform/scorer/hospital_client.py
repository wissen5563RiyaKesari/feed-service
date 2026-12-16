"""Adapter for the provisional Hospital API; reconcile with OpenAPI at IG-3."""

import requests
from urllib.parse import quote


class HospitalError(Exception):
    """Hospital request or response could not be evaluated."""


class HospitalClient:
    def __init__(self, base_url, user, timeout):
        self.base_url = base_url.rstrip("/")
        self.timeout = timeout
        self.session = requests.Session()
        self.session.headers.update({"X-User": user})

    def request(self, method, path, **kwargs):
        try:
            response = self.session.request(
                method, self.base_url + path, timeout=self.timeout, allow_redirects=False, **kwargs)
            if 300 <= response.status_code < 400:
                raise HospitalError(f"{method} {path}: unexpected redirect ({response.status_code})")
            response.raise_for_status()
            return response.json() if response.content else None
        except (requests.RequestException, ValueError) as exc:
            raise HospitalError(f"{method} {path}: {exc}") from exc

    def cases(self):
        cases = {}
        page = 0
        while True:
            result = self.request("GET", "/api/cases", params={"page": page})
            if not isinstance(result, dict) or not isinstance(result.get("content"), list):
                raise HospitalError("Case list must contain a content array")
            total = result.get("totalPages")
            if type(total) is not int or total < 0 or (total == 0 and result["content"]):
                raise HospitalError("Case list must contain a valid totalPages")
            for case in result["content"]:
                if not isinstance(case, dict) or not isinstance(case.get("messageId"), str):
                    raise HospitalError("Case list contains an invalid case")
                index = case.get("recordIndex")
                if not isinstance(index, (str, int)) or isinstance(index, bool):
                    raise HospitalError("Case has an invalid recordIndex")
                key = (case["messageId"], str(index))
                if key in cases:
                    raise HospitalError(f"Duplicate Hospital case for {key}")
                if (not isinstance(case.get("id"), (str, int)) or isinstance(case.get("id"), bool)
                        or str(case["id"]) == ""):
                    raise HospitalError(f"Case {key} has no valid id")
                cases[key] = case
            page += 1
            if page >= total:
                return cases

    def case(self, case_id):
        result = self.request("GET", f"/api/cases/{quote(str(case_id), safe='')}")
        if not isinstance(result, dict):
            raise HospitalError(f"Case {case_id}: expected an object")
        return result

    def action(self, case_id, action, body=None, method="POST"):
        return self.request(method, f"/api/cases/{quote(str(case_id), safe='')}/{action}",
                            **({"json": body} if body is not None else {}))

    def load_directory(self, users):
        self.request("POST", "/api/admin/directory/load", json={"users": users})
