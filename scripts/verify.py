"""Verify v1 schema compatibility and reproducible, non-timing outcomes."""

import json
import re
import sys
import tomllib
from pathlib import Path
from tempfile import TemporaryDirectory

import jsonschema
from pydantic import BaseModel, ValidationError

from harbor.commands import collect, export, read
from harbor.engine import Json, Packet, Report, analyze
from harbor.proof import Context, Observation, Receipt
from scripts.evaluate import SHA


def require(ok: bool, message: str) -> None:
    if not ok:
        raise ValueError(message)


def classify(data: Json) -> list[str]:
    try:
        return list(analyze(Packet.model_validate(data)).rules)
    except ValidationError:
        return ["invalid"]


def comparable(path: Path) -> Json:
    value = read(path)
    timing = value.pop("timing")
    require(
        timing["plan"]["n"] == 24026 and 0 < timing["plan"]["p50_ms"] <= timing["plan"]["p95_ms"],
        "timing",
    )
    return value


def main() -> None:
    meta = tomllib.loads(Path("pyproject.toml").read_text())
    pkg = meta["project"]
    build = meta["build-system"]["requires"]
    require(build == Path("requirements-build.in").read_text().splitlines(), "build input")
    for suffix, expected in [
        ("", pkg["dependencies"]),
        ("-dev", pkg["dependencies"] + build + pkg["optional-dependencies"]["dev"]),
        ("-build", build),
    ]:
        file = "requirements" + suffix + ".txt"
        pins = set(re.findall(r"^([a-zA-Z0-9_.-]+==[^\s]+)", Path(file).read_text(), re.M))
        require(set(expected) <= pins, file)
    for name in ("Dockerfile", "docker-compose.yml", ".github/workflows/ci.yml"):
        require(
            pkg["name"] + ("==" if name == "Dockerfile" else ":") + pkg["version"]
            in Path(name).read_text(),
            name,
        )
    models: list[tuple[str, type[BaseModel]]] = [
        ("packet", Packet),
        ("context", Context),
        ("receipt", Receipt),
        ("plan", Report),
        ("observation", Observation),
    ]
    for key, model in models:
        schema = read(Path(f"docs/{key}-v1.schema.json"))
        require(schema == model.model_json_schema(), "v1 contract changed")
        jsonschema.Draft202012Validator.check_schema(schema)
    cases = json.loads(Path("fixtures/benchmark_data.json").read_bytes())
    require(len(cases) == len({c["case"] for c in cases}) == 20, "regression count")
    for case in cases:
        require(classify(case["record"]) == case["expected"], case["case"])
    original = comparable(Path("reports/benchmark.json"))
    require(original["source_sha256"] == SHA, "benchmark source")
    require(
        original["outcomes"]["planned_unsafe_starts"] == 0
        and original["outcomes"]["planned_avoidable_holds"] == 0,
        "incorrect plans",
    )
    require(
        original["population"]["events"] == 165474 and original["population"]["sessions"] == 24026,
        "population",
    )
    require(original["outcomes"]["first_pending_unsafe_starts"] > 0, "baseline gap")
    for extra in ["reports/repeat.json", *sys.argv[1:]]:
        require(original == comparable(Path(extra)), "replay changed in " + extra)
    with TemporaryDirectory() as d:
        folder = Path(d) / "out"
        export(collect(Path("fixtures/before")), "north", "staff", folder)
        for name in ("review.sarif", "plan.json", "reset.csv", "review.html"):
            require(
                (folder / name).read_text("utf8") == Path("reports", name).read_text("utf8"), name
            )
    print("Verified contracts, dependencies, 20 regressions, evidence exports and repeatability.")


if __name__ == "__main__":
    main()
