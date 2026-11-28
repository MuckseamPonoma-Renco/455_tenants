"""Compare saved filing evidence independently of mutable row links and generated prose."""
from dataclasses import dataclass
from datetime import datetime
import json

from packages.nyc311.address import _normalize_street, _split_full_address
from packages.timeutil import NY


def _words(value):
    return " ".join(value.casefold().split()) if isinstance(value, str) else ""


def _saved_address(building):
    """Unlike constructing a new draft, matching history must never consult current settings."""
    street = _words(building.get("street_address"))
    parsed_street, city, _, postcode = _split_full_address(
        _words(building.get("full_address")) or street)
    street = _normalize_street(street.split(",")[0] or parsed_street)
    borough = _words(building.get("borough") or building.get("city") or city)
    postcode = _words(building.get("zip") or postcode)
    return (street, borough, postcode) if street and (borough or postcode) else None


@dataclass(frozen=True)
class FilingIdentity:
    complaint_type: str
    form: str
    asset: str
    address: tuple[str, str, str] | None
    observed: datetime | None
    primary: str
    original_incident: str
    proofs: frozenset[str]
    description: str

    def matches(self, other):
        if (self.complaint_type, self.form, self.asset) != (other.complaint_type, other.form, other.asset):
            return False
        if self.address and other.address and self.address != other.address:
            return False
        same_time = self.observed == other.observed
        if same_time and self.primary and self.primary == other.primary:
            return True

        # A legacy draft may have multiple witnesses; one shared context message
        # alone cannot identify an event across different original incidents.
        if (self.address and self.address == other.address and self.asset and self.form
                and self.complaint_type and self.observed and same_time and not (self.primary and other.primary)):
            same_origin = bool(self.original_incident and self.original_incident == other.original_incident)
            if self.primary or other.primary:
                primary, legacy = (self.primary, other) if self.primary else (other.primary, self)
                if primary in legacy.proofs and (same_origin or len(legacy.proofs) == 1):
                    return True
            elif same_origin and self.proofs & other.proofs:
                return True
        # Preserve the existing exact-prose guard. In particular, exports round
        # observed times to minutes; distinct witness IDs may report one outage.
        if not self.description or self.description != other.description:
            return False
        if self.observed and other.observed:
            return int(self.observed.timestamp()) // 900 == int(other.observed.timestamp()) // 900
        return same_time


def filing_identity(complaint_type, form_target, payload_json):
    try:
        payload = json.loads(payload_json or "{}")
    except (TypeError, ValueError):
        return None
    if not isinstance(payload, dict):
        return None
    def obj(key):
        value = payload.get(key)
        return value if isinstance(value, dict) else {}

    incident = obj("incident")
    stamp = incident.get("start_ts")
    observed = None
    if isinstance(stamp, str):
        try:
            observed = datetime.fromisoformat(stamp.replace("Z", "+00:00"))
            if observed.tzinfo is None:
                observed = observed.replace(tzinfo=NY)
        except ValueError:
            pass
    refs = incident.get("proof_refs")
    proofs = frozenset(ref.strip() for ref in refs.split(",") if ref.strip()) if isinstance(refs,str) else frozenset()
    primary = obj("source_evidence").get("message_id")
    original = payload.get("incident_id")
    return FilingIdentity(_words(complaint_type), _words(form_target), _words(incident.get("asset")),
                          _saved_address(obj("building")), observed,
                          primary if isinstance(primary,str) else "", original if isinstance(original,str) else "",
                          proofs, _words(payload.get("description")))
