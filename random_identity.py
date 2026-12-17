"""
Random person + address by ISO 3166-1 alpha-2 country code.
Uses randomuser.me when nationality is supported; otherwise synthetic data.
"""

from __future__ import annotations

import logging
import random
import re
import string
from typing import Any

import aiohttp

logger = logging.getLogger(__name__)

# https://randomuser.me/documentation#nationalities (lowercase)
RANDOMUSER_NAT = frozenset(
    {
        "au",
        "br",
        "ca",
        "ch",
        "de",
        "dk",
        "es",
        "fi",
        "fr",
        "gb",
        "ie",
        "in",
        "ir",
        "mx",
        "nl",
        "no",
        "nz",
        "rs",
        "tr",
        "ua",
        "us",
    }
)

# ISO2 → English name (live randomuser.me API — richest identity data)
RANDOMUSER_COUNTRY_NAMES: dict[str, str] = {
    "AU": "Australia",
    "BR": "Brazil",
    "CA": "Canada",
    "CH": "Switzerland",
    "DE": "Germany",
    "DK": "Denmark",
    "ES": "Spain",
    "FI": "Finland",
    "FR": "France",
    "GB": "United Kingdom",
    "IE": "Ireland",
    "IN": "India",
    "IR": "Iran",
    "MX": "Mexico",
    "NL": "Netherlands",
    "NO": "Norway",
    "NZ": "New Zealand",
    "RS": "Serbia",
    "TR": "Türkiye",
    "UA": "Ukraine",
    "US": "United States",
}

# Common ISO2 → display name (synthetic fallback & labels)
_ISO2_NAME: dict[str, str] = {
    "US": "United States",
    "GB": "United Kingdom",
    "UK": "United Kingdom",
    "CA": "Canada",
    "AU": "Australia",
    "DE": "Germany",
    "FR": "France",
    "IT": "Italy",
    "ES": "Spain",
    "NL": "Netherlands",
    "BE": "Belgium",
    "CH": "Switzerland",
    "AT": "Austria",
    "SE": "Sweden",
    "NO": "Norway",
    "DK": "Denmark",
    "FI": "Finland",
    "PL": "Poland",
    "CZ": "Czechia",
    "PT": "Portugal",
    "IE": "Ireland",
    "GR": "Greece",
    "TR": "Türkiye",
    "RU": "Russia",
    "UA": "Ukraine",
    "JP": "Japan",
    "KR": "South Korea",
    "CN": "China",
    "IN": "India",
    "SG": "Singapore",
    "MY": "Malaysia",
    "TH": "Thailand",
    "VN": "Vietnam",
    "PH": "Philippines",
    "ID": "Indonesia",
    "AE": "United Arab Emirates",
    "SA": "Saudi Arabia",
    "IL": "Israel",
    "EG": "Egypt",
    "ZA": "South Africa",
    "NG": "Nigeria",
    "KE": "Kenya",
    "BR": "Brazil",
    "MX": "Mexico",
    "AR": "Argentina",
    "CL": "Chile",
    "CO": "Colombia",
    "NZ": "New Zealand",
    "RS": "Serbia",
    "IR": "Iran",
}

_FIRST = (
    "James",
    "Emma",
    "Liam",
    "Olivia",
    "Noah",
    "Ava",
    "Lucas",
    "Sophia",
    "Mason",
    "Isabella",
    "Ethan",
    "Mia",
    "Alexander",
    "Charlotte",
    "Daniel",
    "Amelia",
    "Mateo",
    "Yuki",
    "Priya",
    "Hans",
    "Fatima",
    "Chen",
    "Ivan",
    "Elena",
)

_LAST = (
    "Smith",
    "Johnson",
    "Williams",
    "Brown",
    "Garcia",
    "Miller",
    "Davis",
    "Martinez",
    "Anderson",
    "Taylor",
    "Thomas",
    "Moore",
    "Martin",
    "Lee",
    "Walker",
    "Hall",
    "Young",
    "King",
    "Wright",
    "Scott",
    "Green",
    "Baker",
    "Nelson",
    "Carter",
)

_STREET_NAMES = (
    "Oak",
    "Maple",
    "Cedar",
    "Pine",
    "Elm",
    "Main",
    "Park",
    "Lake",
    "Hill",
    "River",
    "Sunset",
    "Highland",
)

_STREET_SUFFIX = ("St", "Ave", "Rd", "Blvd", "Ln", "Dr", "Way")

_CITIES = (
    "Riverside",
    "Fairview",
    "Madison",
    "Georgetown",
    "Clinton",
    "Salem",
    "Greenville",
    "Bristol",
    "Ashford",
    "Kingswood",
    "Westbridge",
    "Northfield",
    "Easton",
    "Millbrook",
    "Stonegate",
)


def normalize_country_code(raw: str) -> str | None:
    s = raw.strip().upper()
    if len(s) != 2 or not s.isalpha():
        return None
    if s == "UK":
        s = "GB"
    return s


def country_display_name(alpha2: str) -> str:
    return _ISO2_NAME.get(alpha2.upper(), alpha2.upper())


def _format_street(street: Any) -> str:
    if isinstance(street, dict):
        num = street.get("number", "")
        name = street.get("name", "")
        return f"{num} {name}".strip() or "—"
    if street is None:
        return "—"
    return str(street)


def _format_postcode(pc: Any) -> str:
    if pc is None:
        return "—"
    if isinstance(pc, (int, float)):
        return str(pc)
    s = str(pc).strip()
    return s or "—"


def _parse_randomuser_result(r0: dict[str, Any]) -> dict[str, Any]:
    name = r0.get("name") or {}
    loc = r0.get("location") or {}
    dob = r0.get("dob") or {}
    pid = r0.get("id") or {}
    login = r0.get("login") or {}
    reg = r0.get("registered") or {}
    date_raw = dob.get("date") or ""
    date_short = date_raw[:10] if isinstance(date_raw, str) else ""
    reg_raw = reg.get("date") or ""
    reg_short = reg_raw[:10] if isinstance(reg_raw, str) else ""

    return {
        "source": "randomuser",
        "title": str(name.get("title") or "").strip(),
        "first": str(name.get("first") or "").strip(),
        "last": str(name.get("last") or "").strip(),
        "gender": str(r0.get("gender") or "").strip(),
        "email": str(r0.get("email") or "").strip(),
        "phone": str(r0.get("phone") or "").strip(),
        "cell": str(r0.get("cell") or "").strip(),
        "street": _format_street(loc.get("street")),
        "city": str(loc.get("city") or "").strip() or "—",
        "state": str(loc.get("state") or "").strip(),
        "postcode": _format_postcode(loc.get("postcode")),
        "country": str(loc.get("country") or "").strip() or "—",
        "nat": str(r0.get("nat") or "").upper(),
        "dob": date_short,
        "id_name": str(pid.get("name") or "").strip(),
        "id_value": str(pid.get("value") or "").strip(),
        "username": str(login.get("username") or "").strip(),
        "password": str(login.get("password") or "").strip(),
        "registered_since": reg_short,
        "fallback": False,
        "fallback_reason": "",
    }


def _synthetic_identity(alpha2: str, reason: str = "") -> dict[str, Any]:
    cc = alpha2.upper()
    country = country_display_name(cc)
    first = random.choice(_FIRST)
    last = random.choice(_LAST)
    n = random.randint(1, 9999)
    street = f"{n} {random.choice(_STREET_NAMES)} {random.choice(_STREET_SUFFIX)}"
    city = random.choice(_CITIES)
    state = f"Region {random.randint(1, 99)}"
    postcode = "".join(random.choices("0123456789", k=5))
    email_local = re.sub(r"[^a-z0-9]", "", f"{first}.{last}".lower()) + str(
        random.randint(10, 99)
    )
    return {
        "source": "synthetic",
        "title": random.choice(("Mr", "Ms", "Mrs")),
        "first": first,
        "last": last,
        "gender": random.choice(("male", "female")),
        "email": f"{email_local}@example.com",
        "phone": f"+{random.randint(1, 99)} {random.randint(200, 999)}-{random.randint(200, 999)}-{random.randint(1000, 9999)}",
        "cell": f"+{random.randint(1, 99)} {random.randint(200, 999)}-{random.randint(200, 999)}-{random.randint(1000, 9999)}",
        "street": street,
        "city": city,
        "state": state,
        "postcode": postcode,
        "country": country,
        "nat": cc,
        "dob": f"{random.randint(1970, 2005):04d}-{random.randint(1, 12):02d}-{random.randint(1, 28):02d}",
        "id_name": "",
        "id_value": "",
        "username": "",
        "password": "",
        "registered_since": "",
        "fallback": True,
        "fallback_reason": reason,
    }


_COMPANIES = (
    "Northbridge Logistics",
    "BlueRiver Analytics",
    "Summit Digital Ltd",
    "Crescent Media Group",
    "Atlas Cloud Services",
    "Meridian Retail Co",
    "Harbor Financial",
    "Vertex Systems",
)

_JOB_TITLES = (
    "Operations Manager",
    "Software Engineer",
    "Account Executive",
    "Product Designer",
    "Support Specialist",
    "Data Analyst",
    "HR Coordinator",
    "Marketing Lead",
)


def _random_password() -> str:
    return "".join(random.choices("abcdefghjkmnpqrstuvwxyzABCDEFGHJKMNPQRSTUVWXYZ23456789", k=14))


def enrich_identity_plus(data: dict[str, Any]) -> dict[str, Any]:
    """Fill extended identity fields (credentials, work, synthetic IDs)."""
    if not (data.get("username") or "").strip():
        data["username"] = f"user{random.randint(100000, 999999)}"
    if not (data.get("password") or "").strip():
        data["password"] = _random_password()
    if not (data.get("company") or "").strip():
        data["company"] = random.choice(_COMPANIES)
    if not (data.get("job_title") or "").strip():
        data["job_title"] = random.choice(_JOB_TITLES)
    if not (data.get("website") or "").strip():
        slug = re.sub(r"[^a-z0-9]", "", (data.get("username") or "site").lower())[:16]
        data["website"] = f"https://{slug or 'profile'}.example.net"
    if not (data.get("ssn_style") or "").strip():
        data["ssn_style"] = (
            f"{random.randint(100, 999)}-{random.randint(10, 99)}-{random.randint(1000, 9999)}"
        )
    if not (data.get("drivers_style") or "").strip():
        data["drivers_style"] = (
            f"{random.choice(string.ascii_uppercase)}{random.randint(1000000, 9999999)}"
        )
    return data


async def _fetch_randomuser(nat: str) -> dict[str, Any] | None:
    url = f"https://randomuser.me/api/?nat={nat.lower()}&noinfo"
    timeout = aiohttp.ClientTimeout(total=18)
    try:
        async with aiohttp.ClientSession(timeout=timeout) as session:
            async with session.get(url) as resp:
                if resp.status != 200:
                    return None
                data = await resp.json()
    except Exception as e:
        logger.warning("randomuser.me request failed: %s", e)
        return None

    results = data.get("results") if isinstance(data, dict) else None
    if not results or not isinstance(results[0], dict):
        return None
    return _parse_randomuser_result(results[0])


async def generate_random_identity(country_code: str) -> dict[str, Any] | None:
    """
    Build a random identity dict for the given ISO alpha-2 code.
    Returns None if the code is invalid.
    """
    cc = normalize_country_code(country_code)
    if not cc:
        return None

    nat = cc.lower()

    if nat in RANDOMUSER_NAT:
        parsed = await _fetch_randomuser(nat)
        if parsed:
            return parsed
        return _synthetic_identity(
            cc, "Regional API unavailable — synthetic placeholder."
        )

    return _synthetic_identity(
        cc, "This country is not on the live generator — synthetic placeholder."
    )


async def generate_random_identity_plus(country_code: str) -> dict[str, Any] | None:
    """Full identity pack: base /rand data plus credentials, work, and extra synthetic IDs."""
    base = await generate_random_identity(country_code)
    if not base:
        return None
    return enrich_identity_plus(dict(base))
