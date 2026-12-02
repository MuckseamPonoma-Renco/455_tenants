"""Send one encrypted Web Push. Input and errors never expose subscription or filing links."""

import json
import sys


def send(data, session=None):
    from pywebpush import WebPushException, webpush
    import requests

    class ProviderSession(requests.Session):
        def post(self, url, **kwargs):
            return super().post(url, allow_redirects=False, **kwargs)

    try:
        response = webpush(
            subscription_info=data["subscription"],
            data=json.dumps(data["message"]),
            vapid_private_key=data["private_key"],
            vapid_claims={"sub": data["contact"]},
            headers={"Urgency": "high", "Topic": data["topic"]},
            ttl=data["ttl"],
            timeout=8,
            requests_session=session or ProviderSession(),
        )
        return "accepted" if response.status_code in (200, 201, 202) else "rejected"
    except WebPushException as exc:
        code = exc.response.status_code if exc.response is not None else None
        if code in (404, 410):
            return "subscription_expired"
        return (
            "rejected" if code and 300 <= code < 500 and code != 429 else "unavailable"
        )
    except requests.RequestException:
        return "acceptance_unknown"


if __name__ == "__main__":
    try:
        result = send(json.load(sys.stdin))
    except Exception:
        result = "unavailable"
    print(result)
